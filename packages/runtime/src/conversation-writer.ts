import { FOLD_CHECKPOINT_INTERVAL, writeFoldCheckpoint } from './conversation-fold-checkpoint.ts';
import { getConversationFoldHost } from './conversation-fold-host.ts';
import type {
	CanonicalChildSessionRef,
	ConversationCreatedRecord,
	ConversationRecord,
} from './conversation-records.ts';
import type { IndexedConversationRecord, ReducedInstanceState } from './conversation-reducer.ts';
import { conversationScopeKey, reduceConversationRecords } from './conversation-reducer.ts';
import type {
	ConversationProducerClaim,
	ConversationStreamIdentity,
	ConversationStreamStore,
} from './runtime/conversation-stream-store.ts';
import { formatOffset, parseOffset } from './runtime/stream-offsets.ts';

export interface ConversationRecordScope {
	conversationId: string;
	harness: string;
	session: string;
}

export interface ConversationAppendOptions {
	submission?: { submissionId: string; attemptId: string };
}

type ConversationCreationInput = ConversationCreatedRecord extends infer Record
	? Record extends ConversationCreatedRecord
		? Omit<Record, 'v' | 'id' | 'type' | 'timestamp'>
		: never
	: never;

type WriterLifecycle = { status: 'active' } | { status: 'failed'; error: unknown };

/**
 * How long streamed deltas are coalesced before being appended to the durable
 * stream. The timer only governs mid-block streaming cadence — block boundaries
 * and message completion flush immediately. Lower = smoother live streaming
 * (deltas reach observers sooner, in smaller batches) at the cost of more
 * durable writes; higher = fewer writes but burstier streaming.
 */
const CANONICAL_FLUSH_DELAY_MS = 250;

export class ConversationRecordWriter {
	private lifecycle: WriterLifecycle = { status: 'active' };
	private tail: Promise<void> = Promise.resolve();
	private nextProducerSequence: number;
	private lastKnownOffset: string;
	private foldLoaded = false;
	private pendingRecords: ConversationRecord[] = [];
	private pendingOptions: ConversationAppendOptions | undefined;
	private pendingTimer: ReturnType<typeof setTimeout> | undefined;
	private pendingFlush: Promise<{ offset: string }> | undefined;
	private flushing: Promise<{ offset: string }> | undefined;
	private resolvePending: ((result: { offset: string }) => void) | undefined;
	private rejectPending: ((error: unknown) => void) | undefined;
	private lastFlushStartedAt = 0;

	private batchesSinceFoldCheckpoint = 0;

	private constructor(
		private readonly store: ConversationStreamStore,
		readonly path: string,
		private claim: ConversationProducerClaim,
		private readonly onFailed?: (writer: ConversationRecordWriter) => void,
	) {
		this.nextProducerSequence = claim.nextProducerSequence;
		this.lastKnownOffset = claim.offset;
	}

	static async create(options: {
		store: ConversationStreamStore;
		path: string;
		identity: ConversationStreamIdentity;
		producerId: string;
		onFailed?: (writer: ConversationRecordWriter) => void;
	}): Promise<ConversationRecordWriter> {
		await options.store.createStream(options.path, options.identity);
		const claim = await options.store.acquireProducer(options.path, options.producerId);
		return new ConversationRecordWriter(options.store, options.path, claim, options.onFailed);
	}

	async loadReducedState(): Promise<ReducedInstanceState> {
		this.assertActive();
		const host = getConversationFoldHost(this.store, this.path);
		const cached = host.getCachedState(this.claim.incarnation, this.lastKnownOffset);
		if (cached) {
			this.foldLoaded = true;
			return cached;
		}
		const sequenceBefore = this.nextProducerSequence;
		const loaded = await host.getStateAtHead();
		this.assertActive();
		// A leading-edge flush can advance the stream while the fold loads.
		if (this.nextProducerSequence !== sequenceBefore) return this.loadReducedState();
		this.lastKnownOffset = loaded.recordsThroughOffset;
		this.foldLoaded = true;
		return loaded;
	}

	pinFold(signal: AbortSignal): Disposable | undefined {
		if (signal.aborted) return undefined;
		let releasePin: (() => void) | undefined = getConversationFoldHost(this.store, this.path).pin();
		// A provider that ignores abort must not pin the fold indefinitely.
		const release = () => {
			releasePin?.();
			releasePin = undefined;
		};
		signal.addEventListener('abort', release, { once: true });
		return {
			[Symbol.dispose]() {
				signal.removeEventListener('abort', release);
				release();
			},
		};
	}

	async getConversationLeaf(conversationId: string): Promise<string | null> {
		return (await this.loadReducedState()).conversations.get(conversationId)?.activeLeafId ?? null;
	}

	async hasConversationEntry(conversationId: string, entryId: string): Promise<boolean> {
		return (
			(await this.loadReducedState()).conversations.get(conversationId)?.entries.has(entryId) ??
			false
		);
	}

	async hasRecord(recordId: string): Promise<boolean> {
		return (await this.loadReducedState()).recordsById.has(recordId);
	}

	async getRecord(recordId: string): Promise<IndexedConversationRecord | undefined> {
		return (await this.loadReducedState()).recordsById.get(recordId);
	}

	async getConversation(conversationId: string) {
		return (await this.loadReducedState()).conversations.get(conversationId);
	}

	async findConversation(harness: string, session: string) {
		const state = await this.loadReducedState();
		const conversationId = state.conversationScopes.get(conversationScopeKey(harness, session));
		return conversationId ? state.conversations.get(conversationId) : undefined;
	}

	get offset(): string {
		return this.lastKnownOffset;
	}

	get failed(): boolean {
		return this.lifecycle.status === 'failed';
	}

	append(
		records: readonly ConversationRecord[],
		options: ConversationAppendOptions = {},
	): Promise<{ offset: string }> {
		try {
			this.assertActive();
			return this.appendBatch(records, options);
		} catch (error) {
			return Promise.reject(error);
		}
	}

	enqueue(
		records: readonly ConversationRecord[],
		options: ConversationAppendOptions = {},
	): Promise<{ offset: string }> {
		try {
			this.assertActive();
			if (
				this.pendingRecords.length > 0 &&
				!sameAppendOptions(this.pendingOptions ?? {}, options)
			) {
				throw new Error(
					'[flue] Canonical batch ownership changed before the pending batch flushed.',
				);
			}
			this.pendingOptions = options;
			this.pendingRecords.push(...records);
			this.pendingFlush ??= new Promise<{ offset: string }>((resolve, reject) => {
				this.resolvePending = resolve;
				this.rejectPending = reject;
			});
			if (this.pendingTimer === undefined) {
				if (Date.now() - this.lastFlushStartedAt >= CANONICAL_FLUSH_DELAY_MS) {
					queueMicrotask(() => {
						void this.flush().catch(() => {});
					});
				} else {
					this.pendingTimer = setTimeout(() => {
						void this.flush().catch(() => {});
					}, CANONICAL_FLUSH_DELAY_MS);
				}
			}
			return this.pendingFlush;
		} catch (error) {
			return Promise.reject(error);
		}
	}

	flush(): Promise<{ offset: string }> {
		try {
			this.assertActive();
			if (this.flushing) {
				if (this.pendingRecords.length === 0) return this.flushing;
				return this.flushing.then(() => this.flush());
			}
			if (this.pendingTimer) clearTimeout(this.pendingTimer);
			this.pendingTimer = undefined;
			if (this.pendingRecords.length === 0) {
				return Promise.resolve({
					offset: this.lastKnownOffset,
				});
			}
			this.lastFlushStartedAt = Date.now();
			const records = this.pendingRecords;
			const options = this.pendingOptions ?? {};
			const resolve = this.resolvePending;
			const reject = this.rejectPending;
			this.pendingRecords = [];
			this.pendingOptions = undefined;
			this.pendingFlush = undefined;
			this.resolvePending = undefined;
			this.rejectPending = undefined;
			const operation = this.appendBatch(records, options).then(
				(result) => {
					resolve?.(result);
					return result;
				},
				(error) => {
					reject?.(error);
					throw error;
				},
			);
			this.flushing = operation;
			void operation.then(
				() => {
					if (this.flushing === operation) this.flushing = undefined;
				},
				() => {},
			);
			return operation;
		} catch (error) {
			return Promise.reject(error);
		}
	}

	/**
	 * Append `record` unless a record with its id is already durable, and
	 * return that existing record. The presence check runs inside the writer's
	 * serialized queue, so concurrent callers cannot both observe the record as
	 * absent and append it twice: the second append would carry a fresh
	 * producer sequence that the store's attempt fence rejects, failing the
	 * shared writer.
	 */
	appendIfAbsent(
		record: ConversationRecord,
		options: ConversationAppendOptions = {},
	): Promise<IndexedConversationRecord | undefined> {
		try {
			this.assertActive();
			return this.serialize(async () => {
				const existing = (await this.loadReducedState()).recordsById.get(record.id);
				if (existing) return existing;
				await this.writeBatch([record], options);
				return undefined;
			});
		} catch (error) {
			return Promise.reject(error);
		}
	}

	private appendBatch(
		records: readonly ConversationRecord[],
		options: ConversationAppendOptions,
	): Promise<{ offset: string }> {
		return this.serialize(() => this.writeBatch(records, options));
	}

	private serialize<T>(operation: () => Promise<T>): Promise<T> {
		const result = this.tail.then(operation);
		this.tail = result.then(
			() => {},
			() => {},
		);
		return result;
	}

	/** Runs only inside {@link serialize}. */
	private async writeBatch(
		records: readonly ConversationRecord[],
		options: ConversationAppendOptions,
	): Promise<{ offset: string }> {
		this.assertActive();
		const base = this.foldLoaded ? await this.loadReducedState() : undefined;
		const reduced = base
			? reduceConversationRecords(
					base,
					records,
					formatOffset(parseOffset(base.recordsThroughOffset) + 1),
				)
			: undefined;
		const producerSequence = this.nextProducerSequence;
		const input = {
			path: this.path,
			producerId: this.claim.producerId,
			producerEpoch: this.claim.producerEpoch,
			incarnation: this.claim.incarnation,
			producerSequence,
			...(options.submission ? { submission: options.submission } : {}),
			records,
		};
		try {
			let result: { offset: string };
			try {
				result = await this.store.append(input);
			} catch (firstError) {
				try {
					result = await this.store.append(input);
				} catch {
					throw firstError;
				}
			}
			this.nextProducerSequence = producerSequence + 1;
			this.lastKnownOffset = result.offset;
			if (reduced) {
				reduced.recordsThroughOffset = result.offset;
				getConversationFoldHost(this.store, this.path).adoptState(reduced, this.claim.incarnation);
				// Durable fold checkpoint. The encode is synchronous (states
				// are never mutated after publication, so it reads a stable
				// snapshot); the store write floats off the append's critical
				// path — the batch is durable either way, and a lost
				// checkpoint just means the next cold load folds a longer
				// suffix.
				this.batchesSinceFoldCheckpoint += 1;
				if (this.batchesSinceFoldCheckpoint >= FOLD_CHECKPOINT_INTERVAL) {
					this.batchesSinceFoldCheckpoint = 0;
					writeFoldCheckpoint(this.store, this.path, reduced, this.claim.incarnation);
				}
			}
			return result;
		} catch (error) {
			throw this.fail(error);
		}
	}

	private assertActive(): void {
		if (this.lifecycle.status === 'failed') throw this.lifecycle.error;
	}

	private fail(error: unknown): unknown {
		if (this.lifecycle.status === 'failed') return this.lifecycle.error;
		this.lifecycle = { status: 'failed', error };
		this.onFailed?.(this);
		if (this.pendingTimer) clearTimeout(this.pendingTimer);
		this.pendingTimer = undefined;
		this.pendingRecords = [];
		this.pendingOptions = undefined;
		const reject = this.rejectPending;
		this.pendingFlush = undefined;
		this.resolvePending = undefined;
		this.rejectPending = undefined;
		reject?.(error);
		return error;
	}

	async ensureChildConversation(input: {
		parent: ConversationRecordScope;
		child: Exclude<ConversationCreationInput, { kind: 'root' }>;
		ref: CanonicalChildSessionRef;
	}): Promise<{ offset: string }> {
		const state = await this.loadReducedState();
		const parent = state.conversations.get(input.parent.conversationId);
		if (
			!parent ||
			parent.harness !== input.parent.harness ||
			parent.session !== input.parent.session
		) {
			throw new Error('[flue] Canonical child parent is missing or conflicts with its scope.');
		}
		const existing = state.conversations.get(input.child.conversationId);
		const retained = parent.childConversations.get(input.child.conversationId);
		if (existing || retained) {
			if (
				!existing ||
				!retained ||
				existing.harness !== input.child.harness ||
				existing.session !== input.child.session ||
				existing.affinityKey !== input.child.affinityKey ||
				existing.parentConversationId !== input.parent.conversationId ||
				JSON.stringify(retained) !== JSON.stringify(input.ref)
			) {
				throw new Error('[flue] Canonical child conversation conflicts with retained topology.');
			}
			return { offset: state.recordsThroughOffset };
		}
		const timestamp = input.child.createdAt;
		return this.append([
			{
				v: 1,
				id: `record_conversation_created_${input.child.conversationId}`,
				type: 'conversation_created',
				conversationId: input.child.conversationId,
				harness: input.child.harness,
				session: input.child.session,
				timestamp,
				affinityKey: input.child.affinityKey,
				createdAt: input.child.createdAt,
				...(input.child.kind === 'task'
					? {
							kind: 'task' as const,
							parentConversationId: input.parent.conversationId,
							taskId: input.child.taskId,
							...(input.child.agent ? { agent: input.child.agent } : {}),
						}
					: {
							kind: 'action' as const,
							parentConversationId: input.parent.conversationId,
							actionInvocationId: input.child.actionInvocationId,
						}),
			},
			{
				v: 1,
				id: `record_child_retained_${input.parent.conversationId}_${input.child.conversationId}`,
				type: 'child_session_retained',
				conversationId: input.parent.conversationId,
				harness: input.parent.harness,
				session: input.parent.session,
				timestamp,
				child: input.ref,
			},
		]);
	}

	async ensureConversation(
		input: ConversationCreationInput & {
			timestamp?: string;
		},
	): Promise<{ offset: string }> {
		const state = await this.loadReducedState();
		const existing = state.conversations.get(input.conversationId);
		if (existing) {
			if (
				existing.harness !== input.harness ||
				existing.session !== input.session ||
				existing.affinityKey !== input.affinityKey ||
				existing.parentConversationId !== input.parentConversationId ||
				existing.taskId !== input.taskId ||
				existing.actionInvocationId !== input.actionInvocationId
			) {
				throw new Error(
					'[flue] Canonical conversation identity conflicts with the requested session.',
				);
			}
			return { offset: state.recordsThroughOffset };
		}
		const timestamp = input.timestamp ?? input.createdAt;
		return this.append([
			{
				...input,
				v: 1,
				id: `record_conversation_created_${input.conversationId}`,
				type: 'conversation_created',
				timestamp,
			},
		]);
	}
}

function sameAppendOptions(
	left: ConversationAppendOptions,
	right: ConversationAppendOptions,
): boolean {
	return (
		left.submission?.submissionId === right.submission?.submissionId &&
		left.submission?.attemptId === right.submission?.attemptId
	);
}
