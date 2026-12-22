import {
	type AssistantMessageEventStream,
	type Context,
	createAssistantMessageEventStream,
	fauxAssistantMessage,
	fauxProvider,
	type Provider,
} from '@earendil-works/pi-ai';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { init } from '../src/agent-client.ts';
import type { ConversationStreamChunk } from '../src/conversation-public.ts';
import { useModel } from '../src/hooks/use-model.ts';
import { sqlite } from '../src/node/agent-execution-store.ts';
import { start } from '../src/node/start.ts';
import { agentStreamPath } from '../src/runtime/stream-offsets.ts';
import { readAgentSubmissionUpdates } from '../src/runtime/submission-updates.ts';

function DraftAgent() {
	useModel('draft/fixture');
	return 'Answer the user.';
}

type Step = { text?: string; end: 'stop' | 'fail' | 'fail-for-good' | 'hang' };

/** Plays one scripted step per model call and records the conversation each call received. */
function scriptedProvider(steps: Step[]) {
	const faux = fauxProvider({ provider: 'draft', models: [{ id: 'fixture' }], tokensPerSecond: 0 });
	const requests: Array<Array<{ role: string; text: string }>> = [];
	const streamSimple: Provider['streamSimple'] = (model, context: Context, options) => {
		requests.push(
			context.messages.flatMap((message) => {
				if (message.role === 'system' || message.role === 'toolResult') return [];
				// Pi drops these before every provider request.
				if (
					message.role === 'assistant' &&
					(message.stopReason === 'error' || message.stopReason === 'aborted')
				)
					return [];
				const text =
					typeof message.content === 'string'
						? message.content
						: message.content.map((block) => (block.type === 'text' ? block.text : '')).join('');
				return [{ role: message.role, text }];
			}),
		);
		const step = steps[requests.length - 1];
		if (!step) throw new Error('The model was called more often than the script expects');
		const stream: AssistantMessageEventStream = createAssistantMessageEventStream();
		const content = step.text ? [{ type: 'text' as const, text: step.text }] : [];
		const message = {
			...fauxAssistantMessage(''),
			content,
			api: model.api,
			provider: model.provider,
			model: model.id,
		};
		const fail = (reason: 'error' | 'aborted', errorMessage: string) => {
			const error = { ...message, stopReason: reason, errorMessage };
			stream.push({ type: 'error', reason, error });
			stream.end(error);
		};
		stream.push({ type: 'start', partial: { ...message, content: [] } });
		if (step.text) {
			stream.push({ type: 'text_start', contentIndex: 0, partial: message });
			stream.push({ type: 'text_delta', contentIndex: 0, delta: step.text, partial: message });
		}
		if (step.end === 'stop') {
			stream.push({
				type: 'text_end',
				contentIndex: 0,
				content: step.text ?? '',
				partial: message,
			});
			stream.push({ type: 'done', reason: 'stop', message });
			stream.end(message);
		} else if (step.end === 'hang')
			options?.signal?.addEventListener('abort', () => fail('aborted', 'Request was aborted'), {
				once: true,
			});
		else fail('error', step.end === 'fail' ? '503 service unavailable' : 'invalid request');
		return stream;
	};
	return { provider: { ...faux.provider, streamSimple }, requests };
}

const cleanups: Array<() => unknown> = [];
beforeEach(() => {
	// The retry delay is a base of 2 to 8 seconds times 0.75 plus a quarter of this value.
	vi.spyOn(Math, 'random').mockReturnValue(-2.96);
});
afterEach(async () => {
	vi.restoreAllMocks();
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function scriptedAgent(steps: Step[]) {
	const adapter = sqlite();
	cleanups.push(() => adapter.close?.());
	await adapter.migrate?.();
	const stores = await adapter.connect();
	const { provider, requests } = scriptedProvider(steps);
	const runtime = await start({
		agents: [DraftAgent],
		db: { connect: () => stores },
		providers: [provider],
	});
	cleanups.push(() => runtime.stop());
	const updates = async (submissionId: string) => {
		const { chunks } = await readAgentSubmissionUpdates({
			store: stores.conversationStreamStore,
			path: agentStreamPath('DraftAgent', 'one'),
			submissionId,
		});
		return chunks;
	};
	const shown = async (submissionId: string) => showAnswer(await updates(submissionId));
	return { agent: init(DraftAgent, { id: 'one' }), requests, shown, updates };
}

const failures = (chunks: readonly ConversationStreamChunk[]) =>
	chunks.flatMap((chunk) =>
		chunk.type === 'message-completed' && chunk.failure ? [chunk.failure] : [],
	);

/** What a consumer that follows the submission shows: a failed step's text goes when a retry writes. */
function showAnswer(chunks: readonly ConversationStreamChunk[]) {
	let answer = '';
	let stepStart = 0;
	let failed = false;
	for (const chunk of chunks) {
		if (chunk.type === 'message-delta' && chunk.kind === 'text') {
			if (failed) answer = answer.slice(0, stepStart);
			failed = false;
			answer += chunk.delta;
		} else if (chunk.type === 'message-completed') {
			if (chunk.failure) failed = true;
			else stepStart = answer.length;
		}
	}
	return answer;
}

const user = (text: string) => ({ role: 'user', text });
const assistant = (text: string) => ({ role: 'assistant', text });

it.each<{ name: string; steps: Step[]; kept: string; retryable: boolean }>([
	{
		name: 'the last draft when every retry wrote one',
		steps: [
			{ text: 'Draft one', end: 'fail' },
			{ text: 'Draft two', end: 'fail' },
			{ text: 'Draft three', end: 'fail' },
			{ text: 'Draft four', end: 'fail' },
		],
		kept: 'Draft four',
		retryable: true,
	},
	{
		name: 'the first draft when the retries wrote nothing',
		steps: [{ text: 'Draft one', end: 'fail' }, { end: 'fail' }, { end: 'fail' }, { end: 'fail' }],
		kept: 'Draft one',
		retryable: true,
	},
	{
		name: 'the draft of a failure that is not retried',
		steps: [{ text: 'Draft one', end: 'fail-for-good' }],
		kept: 'Draft one',
		retryable: false,
	},
])(
	'a failed answer keeps $name, on screen and for the next turn',
	async ({ steps, kept, retryable }) => {
		const { agent, requests, shown, updates } = await scriptedAgent([
			...steps,
			{ text: 'Done', end: 'stop' },
		]);
		const receipt = await agent.dispatch('Hello');
		await expect(agent.read(receipt)).rejects.toMatchObject({ outcome: 'failed' });
		expect(await shown(receipt.submissionId)).toBe(kept);
		expect(failures(await updates(receipt.submissionId))).toEqual(
			steps.map(() => ({
				message: retryable ? '503 service unavailable' : 'invalid request',
				retryable,
			})),
		);
		// A retry starts over and never continues its own failed draft.
		for (const request of requests) expect(request).toEqual([user('Hello')]);

		await agent.read(await agent.dispatch('Go on'));
		expect(requests.at(-1)).toEqual([user('Hello'), assistant(kept), user('Go on')]);
	},
);

it('a retry that succeeds leaves nothing of the failed draft', async () => {
	const { agent, requests, shown } = await scriptedAgent([
		{ text: 'Draft one', end: 'fail' },
		{ text: 'Answer', end: 'stop' },
		{ text: 'Done', end: 'stop' },
	]);
	const receipt = await agent.dispatch('Hello');
	await agent.read(receipt);
	expect(await shown(receipt.submissionId)).toBe('Answer');
	await agent.read(await agent.dispatch('Go on'));
	expect(requests.at(-1)).toEqual([user('Hello'), assistant('Answer'), user('Go on')]);
});

it.each([
	{ name: 'its own text', retry: 'Draft two', kept: 'Draft two' },
	{ name: 'the failed draft when it wrote nothing', retry: undefined, kept: 'Draft one' },
])('a retry stopped by the user keeps $name', async ({ retry, kept }) => {
	const { agent, requests, shown } = await scriptedAgent([
		{ text: 'Draft one', end: 'fail' },
		{ ...(retry ? { text: retry } : {}), end: 'hang' },
		{ text: 'Done', end: 'stop' },
	]);
	const receipt = await agent.dispatch('Hello');
	await expect.poll(() => requests.length).toBe(2);
	if (retry) await expect.poll(() => shown(receipt.submissionId)).toBe(retry);
	await agent.abort();
	await expect(agent.read(receipt)).rejects.toMatchObject({ outcome: 'aborted' });
	expect(await shown(receipt.submissionId)).toBe(kept);

	await agent.read(await agent.dispatch('Go on'));
	const next = requests.at(-1) ?? [];
	expect(next.filter((message) => message.role === 'assistant')).toEqual([assistant(kept)]);
	expect(next[2]?.text).toContain('aborted');
});
