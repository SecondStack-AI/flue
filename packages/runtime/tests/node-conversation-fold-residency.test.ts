import { fauxAssistantMessage, fauxProvider } from '@earendil-works/pi-ai';
import { expect, it } from 'vitest';
import { init } from '../src/agent-client.ts';
import { getConversationFoldHost } from '../src/conversation-fold-host.ts';
import { useModel } from '../src/hooks/use-model.ts';
import { sqlite } from '../src/node/agent-execution-store.ts';
import { start } from '../src/node/start.ts';
import { agentStreamPath } from '../src/runtime/stream-offsets.ts';

function ResidencyAgent() {
	useModel('fold-residency/fixture');
	return 'Answer the user.';
}

it('evicts settled folds and rehydrates history without rotating producers', async () => {
	const adapter = sqlite();
	await adapter.migrate?.();
	const stores = await adapter.connect();
	const db = { connect: () => stores, close: () => adapter.close?.() };
	const provider = fauxProvider({
		provider: 'fold-residency',
		models: [{ id: 'fixture' }],
		tokensPerSecond: 0,
	});
	const activeStarted = Promise.withResolvers<void>();
	const activeAnswer = Promise.withResolvers<ReturnType<typeof fauxAssistantMessage>>();
	provider.setResponses([
		fauxAssistantMessage('First answer'),
		() => {
			activeStarted.resolve();
			return activeAnswer.promise;
		},
		...Array.from({ length: 65 }, () => fauxAssistantMessage('OK')),
		(context) => {
			const history = JSON.stringify(context.messages);
			return fauxAssistantMessage(
				history.includes('First input') && history.includes('First answer')
					? 'Resumed with history'
					: 'Missing history',
			);
		},
	]);
	await using _runtime = await start({
		agents: [ResidencyAgent],
		db,
		providers: [provider.provider],
	});
	const { conversationStreamStore: store } = stores;
	const first = init(ResidencyAgent, { id: 'first' });
	const firstReceipt = await first.dispatch('First input');
	expect((await first.read(firstReceipt)).text).toBe('First answer');
	const firstPath = agentStreamPath('ResidencyAgent', 'first');
	const firstFold = getConversationFoldHost(store, firstPath);
	const firstProducer = await store.getMeta(firstPath);

	const active = init(ResidencyAgent, { id: 'active' });
	const activeReceipt = await active.dispatch('Keep this turn active');
	await activeStarted.promise;
	const activePath = agentStreamPath('ResidencyAgent', 'active');
	const activeFold = getConversationFoldHost(store, activePath);
	const activeProducer = await store.getMeta(activePath);
	try {
		for (let index = 0; index < 65; index += 1) {
			const instance = init(ResidencyAgent, { id: `churn-${index}` });
			expect((await instance.read(await instance.dispatch('New instance'))).text).toBe('OK');
		}
		expect(getConversationFoldHost(store, firstPath)).not.toBe(firstFold);
		expect(getConversationFoldHost(store, activePath)).toBe(activeFold);
		expect(await store.getMeta(activePath)).toEqual(activeProducer);
	} finally {
		activeAnswer.resolve(fauxAssistantMessage('Finished active turn'));
	}
	expect((await active.read(activeReceipt)).text).toBe('Finished active turn');

	const resumed = await first.dispatch('Use the previous turn');
	expect(resumed.uid).toBe(firstReceipt.uid);
	expect((await first.read(resumed)).text).toBe('Resumed with history');
	expect(await store.getMeta(firstPath)).toMatchObject({
		producerEpoch: firstProducer?.producerEpoch,
	});
});
