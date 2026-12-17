import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import {
	type AssistantMessageEventStream,
	createAssistantMessageEventStream,
	fauxAssistantMessage,
	fauxProvider,
	type Provider,
} from '@earendil-works/pi-ai';
import { expect, it, vi } from 'vitest';
import { init } from '../src/agent-client.ts';
import { encodeReducedInstanceState } from '../src/conversation-fold-checkpoint.ts';
import { getConversationFoldHost } from '../src/conversation-fold-host.ts';
import {
	type ConversationStreamChunk,
	projectAgentConversationSnapshot,
} from '../src/conversation-public.ts';
import { loadReducedConversationState } from '../src/conversation-reader.ts';
import type { ConversationRecord } from '../src/conversation-records.ts';
import {
	createReducedInstanceState,
	reduceConversationRecords,
	type ReducedInstanceState,
} from '../src/conversation-reducer.ts';
import { useAgentStart } from '../src/hooks/use-agent-start.ts';
import { useDataWriter } from '../src/hooks/use-data-writer.ts';
import { useModel } from '../src/hooks/use-model.ts';
import { sqlite } from '../src/node/agent-execution-store.ts';
import { start } from '../src/node/start.ts';
import { InMemoryConversationStreamStore } from '../src/runtime/conversation-stream-store.ts';
import { agentStreamPath } from '../src/runtime/stream-offsets.ts';
import { readAgentSubmissionUpdates } from '../src/runtime/submission-updates.ts';

let writeNotice: (data: unknown) => void = () => {
	throw new Error('The agent has not started');
};
let noticeFromStartHook: string | undefined;

function NoticeAgent() {
	useModel('notice/fixture');
	const write = useDataWriter('notice');
	writeNotice = write;
	useAgentStart(() => {
		if (noticeFromStartHook !== undefined) write(noticeFromStartHook);
	});
	return 'Answer the user.';
}

/** Opens every message at once, then holds the call until the test releases its answer. */
function waitingProvider() {
	const faux = fauxProvider({
		provider: 'notice',
		models: [{ id: 'fixture' }],
		tokensPerSecond: 0,
	});
	const calls: Array<{ answer(text: string): void; fail(error: string): void }> = [];
	const streamSimple: Provider['streamSimple'] = (model, _context, options) => {
		const stream: AssistantMessageEventStream = createAssistantMessageEventStream();
		const message = (content: Parameters<typeof fauxAssistantMessage>[0], extra = {}) => ({
			...fauxAssistantMessage(content),
			api: model.api,
			provider: model.provider,
			model: model.id,
			...extra,
		});
		const fail = (reason: 'error' | 'aborted', errorMessage: string) => {
			const error = message('', { stopReason: reason, errorMessage, content: [] });
			stream.push({ type: 'error', reason, error });
			stream.end(error);
		};
		stream.push({ type: 'start', partial: message('', { content: [] }) });
		options?.signal?.addEventListener(
			'abort',
			() => {
				writeNotice('abandoned');
				fail('aborted', 'Request was aborted');
			},
			{ once: true },
		);
		calls.push({
			answer(text) {
				const partial = message(text);
				stream.push({ type: 'text_start', contentIndex: 0, partial });
				stream.push({ type: 'text_delta', contentIndex: 0, delta: text, partial });
				stream.push({ type: 'text_end', contentIndex: 0, content: text, partial });
				stream.push({ type: 'done', reason: 'stop', message: partial });
				stream.end(partial);
			},
			fail: (error) => fail('error', error),
		});
		return stream;
	};
	return { provider: { ...faux.provider, streamSimple }, calls };
}

async function noticeRuntime() {
	const adapter = sqlite();
	await adapter.migrate?.();
	const stores = await adapter.connect();
	const { provider, calls } = waitingProvider();
	const options = {
		agents: [NoticeAgent],
		db: { connect: () => stores },
		providers: [provider],
	};
	const store = stores.conversationStreamStore;
	const path = agentStreamPath('NoticeAgent', 'one');
	const call = async (index: number) => {
		// Covers the runtime's backoff before it retries a failed call.
		await expect.poll(() => calls.length, { timeout: 10_000 }).toBe(index + 1);
		const call = calls[index];
		if (!call) throw new Error('The model call is missing');
		return call;
	};
	/** The assistant parts a client reads after a reconnect, from the warm fold and from the log. */
	const assistantParts = async () => {
		const warm = await getConversationFoldHost(store, path).getStateAtHead();
		const { batches } = await store.read(path, { offset: '-1' });
		const cold = batches.reduce(
			(state, batch) => reduceConversationRecords(state, batch.records, batch.offset),
			createReducedInstanceState(),
		);
		expect(responseParts(warm)).toEqual(responseParts(cold));
		return responseParts(cold);
	};
	return { options, store, path, call, assistantParts, close: () => adapter.close?.() };
}

function responseParts(state: ReducedInstanceState) {
	return projectAgentConversationSnapshot(state)
		?.messages.filter((message) => message.role === 'assistant')
		.map((message) => message.parts);
}

const text = (value: string) => ({ type: 'text', text: value, state: 'done' });
const notice = (data: string) => ({ type: 'data-notice', data });

it('delivers writes while the first model call waits, live and after a reconnect', async () => {
	const { options, store, path, call, assistantParts, close } = await noticeRuntime();
	try {
		noticeFromStartHook = 'preparing';
		await using _runtime = await start(options);
		const agent = init(NoticeAgent, { id: 'one' });
		const receipt = await agent.dispatch('Hello');
		const live: ConversationStreamChunk[] = [];
		const reply = agent.read(receipt, { onEvent: (chunk) => live.push(chunk) });
		const model = await call(0);
		const seen = () => live.flatMap((chunk) => (chunk.type === 'data-part' ? [chunk.data] : []));
		await expect.poll(seen).toEqual(['preparing']);
		writeNotice('waiting');
		await expect.poll(seen).toEqual(['preparing', 'waiting']);
		expect(await assistantParts()).toEqual([[notice('waiting')]]);
		const { chunks } = await readAgentSubmissionUpdates({
			store,
			path,
			submissionId: receipt.submissionId,
		});
		expect(chunks.map((chunk) => chunk.type).slice(-3)).toEqual([
			'message-started',
			'data-part',
			'data-part',
		]);

		writeNotice('started');
		model.answer('Done');
		expect(await reply).toMatchObject({ text: 'Done', data: { notice: ['started'] } });
		expect(seen()).toEqual(['preparing', 'waiting', 'started']);
		expect(await assistantParts()).toEqual([[notice('started'), text('Done')]]);
	} finally {
		noticeFromStartHook = undefined;
		await close();
	}
});

it('settles a cancelled wait with its last write and answers the next message', async () => {
	const { options, call, assistantParts, close } = await noticeRuntime();
	try {
		await using _runtime = await start(options);
		const agent = init(NoticeAgent, { id: 'one' });
		const receipt = await agent.dispatch('Hello');
		await call(0);
		writeNotice('waiting');
		await expect.poll(assistantParts).toEqual([[notice('waiting')]]);
		await agent.abort();
		await expect(agent.read(receipt)).rejects.toMatchObject({ outcome: 'aborted' });
		expect(await assistantParts()).toEqual([[notice('abandoned')]]);

		const next = await agent.dispatch('Again');
		(await call(1)).answer('Second');
		expect((await agent.read(next)).text).toBe('Second');
		expect(await assistantParts()).toEqual([[notice('abandoned')], [text('Second')]]);
	} finally {
		await close();
	}
});

it('keeps one data part when a failed model call is retried', async () => {
	const { options, call, assistantParts, close } = await noticeRuntime();
	try {
		await using _runtime = await start(options);
		const agent = init(NoticeAgent, { id: 'one' });
		const receipt = await agent.dispatch('Hello');
		const failed = await call(0);
		writeNotice('waiting');
		failed.fail('503 service unavailable');
		const retried = await call(1);
		writeNotice('started');
		retried.answer('Done');
		expect(await agent.read(receipt)).toMatchObject({
			text: 'Done',
			data: { notice: ['started'] },
		});
		expect(await assistantParts()).toEqual([[notice('started'), text('Done')]]);
	} finally {
		await close();
	}
}, 15_000);

it('recovers an attempt that stopped while its first model call waited', async () => {
	const { options, store, path, call, assistantParts, close } = await noticeRuntime();
	try {
		const agent = init(NoticeAgent, { id: 'one' });
		// The log must end where a crash leaves it, so the lost runtime's shutdown writes nothing.
		const append = store.append.bind(store);
		const receipt = await (async () => {
			await using _lost = await start(options);
			const receipt = await agent.dispatch('Hello');
			await call(0);
			writeNotice('waiting');
			await expect.poll(assistantParts).toEqual([[notice('waiting')]]);
			writeNotice = () => {};
			store.append = () => Promise.reject(new Error('The process is gone'));
			return receipt;
		})();
		store.append = append;
		const { batches } = await store.read(path, { offset: '-1' });
		expect(batches.at(-1)?.records.at(-1)?.type).toBe('message_data_write');

		await using _recovered = await start({ ...options, reclaimLeasesOnStartup: true });
		const retried = await call(1);
		writeNotice('started');
		retried.answer('Done');
		expect(await agent.read(receipt)).toMatchObject({
			text: 'Done',
			data: { notice: ['started'] },
		});
		expect((await assistantParts())?.flat()).toEqual([notice('started'), text('Done')]);
	} finally {
		await close();
	}
});

/** A log as every earlier release wrote it: each data write follows a completed step. */
function storedRecords(): ConversationRecord[] {
	const envelope = {
		v: 2 as const,
		conversationId: 'conv',
		harness: 'default',
		session: 'default',
		timestamp: '2026-10-29T00:00:00.000Z',
	};
	const owned = { ...envelope, submissionId: 'target', attemptId: 'attempt' };
	const modelInfo = { api: 'openai-completions', provider: 'test', model: 'test' };
	const usage = {
		input: 1,
		output: 1,
		cacheRead: 0,
		cacheWrite: 0,
		totalTokens: 2,
		cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
	};
	const step = (id: string, parentId: string, answer: string): ConversationRecord[] => [
		{
			...owned,
			type: 'assistant_message_started',
			id: `${id}_s`,
			messageId: id,
			parentId,
			modelInfo,
		},
		{
			...owned,
			type: 'assistant_text_started',
			id: `${id}_t`,
			messageId: id,
			blockId: `${id}_b`,
			blockIndex: 0,
		},
		{
			...owned,
			type: 'assistant_text_delta',
			id: `${id}_d`,
			messageId: id,
			blockId: `${id}_b`,
			sequence: 0,
			delta: answer,
		},
		{
			...owned,
			type: 'assistant_text_completed',
			id: `${id}_c`,
			messageId: id,
			blockId: `${id}_b`,
			deltaCount: 1,
		},
		{
			...owned,
			type: 'assistant_message_completed',
			id: `${id}_e`,
			messageId: id,
			stopReason: 'stop',
			usage,
		},
	];
	const write = (id: string, name: string): ConversationRecord => ({
		...owned,
		type: 'message_data_write',
		id,
		name,
		data: id,
	});
	const second = step('entry_two', 'entry_one', 'Two');
	return [
		{
			...envelope,
			type: 'conversation_created',
			id: 'born',
			kind: 'root',
			affinityKey: 'conv',
			createdAt: envelope.timestamp,
		},
		{
			...owned,
			type: 'user_message',
			id: 'input',
			messageId: 'entry_input',
			parentId: null,
			content: [{ type: 'text', text: 'Hello' }],
		},
		...step('entry_one', 'entry_input', 'One'),
		write('after-first', 'a'),
		...second.slice(0, 3),
		write('during-second', 'b'),
		...second.slice(3),
		write('after-second', 'c'),
	];
}

it('projects stored writes that follow a completed step as before', () => {
	const state = reduceConversationRecords(createReducedInstanceState(), storedRecords(), '0');
	expect(responseParts(state)).toEqual([
		[
			text('One'),
			{ type: 'data-a', data: 'after-first' },
			{ type: 'data-b', data: 'during-second' },
			text('Two'),
			{ type: 'data-c', data: 'after-second' },
		],
	]);
	// The fold of an old log gains no new field.
	expect(encodeReducedInstanceState(state)).not.toContain('anchorBlockCount');
});

it('continues a checkpoint written by 2.3.0-secondstack.16 without a rebuild', async () => {
	// Written by that release's own fold of `storedRecords()`, cut while the second step streams.
	const checkpoint = JSON.parse(
		readFileSync(
			join(import.meta.dirname, 'fixtures/fold-checkpoint-2.3.0-secondstack.16.json'),
			'utf8',
		),
	);
	const turn = {
		v: 2 as const,
		conversationId: 'conv',
		harness: 'default',
		session: 'default',
		timestamp: '2026-10-29T00:00:00.000Z',
		submissionId: 'next',
		attemptId: 'attempt-next',
	};
	const records: ConversationRecord[] = [
		...storedRecords(),
		{
			...turn,
			type: 'submission_settled',
			id: 'settled',
			submissionId: 'target',
			outcome: 'completed',
		},
		{
			...turn,
			type: 'user_message',
			id: 'next-input',
			messageId: 'entry_next_input',
			parentId: 'entry_two',
			content: [{ type: 'text', text: 'Again' }],
		},
		{
			...turn,
			type: 'assistant_message_started',
			id: 'next-started',
			messageId: 'entry_three',
			parentId: 'entry_next_input',
			modelInfo: { api: 'openai-completions', provider: 'test', model: 'test' },
		},
		{ ...turn, type: 'message_data_write', id: 'early', name: 'notice', data: 'waiting' },
	];
	const store = new InMemoryConversationStreamStore();
	const path = agentStreamPath('NoticeAgent', 'stored');
	await store.createStream(path, { agentName: 'NoticeAgent', instanceId: 'stored' });
	const claim = await store.acquireProducer(path, 'test');
	for (const [producerSequence, record] of records.entries()) {
		const { submissionId, attemptId } = record;
		await store.append({
			path,
			...claim,
			producerSequence,
			records: [record],
			...(submissionId && attemptId ? { submission: { submissionId, attemptId } } : {}),
		});
	}
	const rebuilt = await loadReducedConversationState({ store, path });

	const meta = await store.getMeta(path);
	if (!meta) throw new Error('The stored stream is missing');
	await store.putFoldCheckpoint(path, { ...checkpoint, incarnation: meta.incarnation });
	const read = vi.spyOn(store, 'read');
	const continued = await loadReducedConversationState({ store, path });
	expect(read.mock.calls[0]?.[1]?.offset).toBe(checkpoint.offset);
	// The stored form turns every Map into a list, so this also compares the order of entries.
	const stored = (state: ReducedInstanceState) => JSON.parse(encodeReducedInstanceState(state));
	expect(stored(continued)).toStrictEqual(stored(rebuilt));
	expect(responseParts(continued)?.at(-1)).toEqual([notice('waiting')]);
});
