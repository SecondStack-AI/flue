import { writeFoldCheckpoint } from './conversation-fold-checkpoint.ts';
import { loadReducedConversationState } from './conversation-reader.ts';
import {
	type ReducedInstanceState,
	reduceConversationRecords,
	reduceConversationRecordsInPlace,
} from './conversation-reducer.ts';
import type { ConversationStreamStore } from './runtime/conversation-stream-store.ts';
import { parseOffset } from './runtime/stream-offsets.ts';

/**
 * One resident reduced-state fold per (store, path), shared by every reader
 * and by the instance's writer.
 *
 * Reads served from a host fold only the batches appended since the last
 * call instead of replaying the stream from the origin; the writer adopts
 * its post-append state into the same host, so on a warm instance the writer
 * and all readers use a single state object.
 *
 * The host is fold-only: it never creates streams and never acquires the
 * producer, so a read can never fence out a live writer (acquiring the
 * producer bumps the epoch; on Node several processes hold claims over one
 * store). The cached state is exactly what a from-scratch
 * `loadReducedConversationState` produces at the same offset — including for
 * streams that do not exist, where both yield an empty state and callers
 * detect absence via `getMeta`, as today.
 *
 * Failure atomicity mirrors the writer's incremental path: new batches fold
 * into a clone and the reference swaps only on success, so a poisoned batch
 * fails the request loudly and leaves the cached state intact. Entries are
 * keyed by stream incarnation — a store that was wiped and regrown discards
 * the cached fold.
 */
export class ConversationFoldHost {
	private state: ReducedInstanceState | undefined;
	private incarnation: string | undefined;
	private chain: Promise<unknown> = Promise.resolve();
	private pins = 0;

	constructor(
		private readonly store: ConversationStreamStore,
		readonly path: string,
		private readonly trimRegistry: () => void,
	) {}

	getCachedState(incarnation: string, offset: string): ReducedInstanceState | undefined {
		if (this.incarnation === incarnation && this.state?.recordsThroughOffset === offset) {
			return this.state;
		}
	}

	/**
	 * The reduced state at the durable head. Calls are serialized so
	 * concurrent readers share one advancement; the returned state is shared
	 * and must not be mutated — fold forward with the cloning reducer
	 * (`projectConversationRead` already does).
	 */
	getStateAtHead(): Promise<ReducedInstanceState> {
		const operation = this.chain.then(() => this.advanceToHead());
		this.chain = operation.then(
			() => {},
			() => {},
		);
		return operation;
	}

	/**
	 * Adopt a post-append state from the instance's writer. Keeps the host at
	 * head without a store read. Ignored when the host already holds a
	 * strictly newer state of the same incarnation.
	 */
	adoptState(state: ReducedInstanceState, incarnation: string): ReducedInstanceState {
		if (this.incarnation !== incarnation) {
			this.state = undefined;
			this.incarnation = incarnation;
		}
		if (
			!this.state ||
			parseOffset(state.recordsThroughOffset) >= parseOffset(this.state.recordsThroughOffset)
		) {
			this.state = state;
		}
		return this.state;
	}

	/** Active execution can pin its fold across writes and reads. */
	pin(): () => void {
		this.pins += 1;
		return () => {
			this.pins -= 1;
			if (this.pins === 0) this.trimRegistry();
		};
	}

	get pinned(): boolean {
		return this.pins > 0;
	}

	private async advanceToHead(): Promise<ReducedInstanceState> {
		const meta = await this.store.getMeta(this.path);
		if (!meta) {
			// Mirror the from-scratch loader on a missing stream: an empty state,
			// not an error — callers detect absence via their own getMeta. Not
			// cached: the stream may be created (or recreated) at any time.
			this.state = undefined;
			this.incarnation = undefined;
			return loadReducedConversationState({ store: this.store, path: this.path });
		}
		if (this.incarnation !== meta.incarnation) {
			this.state = undefined;
			this.incarnation = meta.incarnation;
		}
		if (!this.state) {
			const loaded = await loadReducedConversationState({ store: this.store, path: this.path });
			// An append may have advanced the fold while the cold load awaited storage.
			if (this.incarnation !== meta.incarnation) return loaded;
			const state = this.adoptState(loaded, meta.incarnation);
			writeFoldCheckpoint(this.store, this.path, state, meta.incarnation);
			return state;
		}
		// Fold the suffix into a clone and swap on success. The first new batch
		// pays the failure-atomicity clone (reduceConversationRecords); the rest
		// of the window folds in place on that private clone. The base is
		// snapshotted with the cursor: the writer may adopt a newer state while
		// a read below awaits the store, and folding the window onto that
		// adopted state would re-apply its own batch.
		const base = this.state;
		let next: ReducedInstanceState | undefined;
		let offset = base.recordsThroughOffset;
		while (true) {
			const read = await this.store.read(this.path, { offset, limit: 1000 });
			for (const batch of read.batches) {
				if (next) {
					reduceConversationRecordsInPlace(next, batch.records, batch.offset);
				} else {
					next = reduceConversationRecords(base, batch.records, batch.offset);
				}
				offset = batch.offset;
			}
			if (read.upToDate) break;
		}
		// The writer may have adopted a newer state while this advance awaited
		// the store; keep whichever reflects more of the stream.
		if (
			next &&
			parseOffset(next.recordsThroughOffset) > parseOffset(this.state.recordsThroughOffset)
		) {
			this.state = next;
		}
		return this.state;
	}
}

const MAX_CACHED_FOLDS = 64;

const hostsByStore = new WeakMap<ConversationStreamStore, Map<string, ConversationFoldHost>>();

function trimConversationFolds(
	hosts: Map<string, ConversationFoldHost>,
	accessed?: ConversationFoldHost,
): void {
	if (hosts.size <= MAX_CACHED_FOLDS) return;
	for (const [path, host] of hosts) {
		if (hosts.size <= MAX_CACHED_FOLDS) break;
		if (!host.pinned && host !== accessed) hosts.delete(path);
	}
}

/** Shared LRU per store. Pinned folds can exceed the cap while work is active. */
export function getConversationFoldHost(
	store: ConversationStreamStore,
	path: string,
): ConversationFoldHost {
	let hosts = hostsByStore.get(store);
	if (!hosts) {
		hosts = new Map();
		hostsByStore.set(store, hosts);
	}
	const existing = hosts.get(path);
	if (existing) {
		hosts.delete(path);
		hosts.set(path, existing);
		return existing;
	}
	const registry = hosts;
	const host = new ConversationFoldHost(store, path, () => trimConversationFolds(registry));
	registry.set(path, host);
	trimConversationFolds(registry, host);
	return host;
}
