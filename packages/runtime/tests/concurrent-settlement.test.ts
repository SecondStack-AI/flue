import { expect, it } from 'vitest';
import type { AgentSubmissionStore } from '../src/agent-execution-store.ts';
import { ConversationRecordWriter } from '../src/conversation-writer.ts';
import { sqlite } from '../src/node/agent-execution-store.ts';
import { finalizePendingSettlement } from '../src/runtime/agent-submissions.ts';
import type { ConversationStreamStore } from '../src/runtime/conversation-stream-store.ts';

const path = 'agents/assistant/agent-1';
const attempt = { submissionId: 'direct-1', attemptId: 'attempt-1' };
const timestamp = '2026-11-29T00:00:00.000Z';
const settlement = {
	v: 1 as const,
	id: 'record_direct-submission:direct-1:settled',
	type: 'submission_settled' as const,
	conversationId: 'conversation-1',
	harness: 'default',
	session: 'default',
	timestamp,
	...attempt,
	outcome: 'completed' as const,
};

async function reservedSettlement() {
	const adapter = sqlite();
	await adapter.migrate?.();
	const { submissionStore, conversationStreamStore } = await adapter.connect();
	const writer = await ConversationRecordWriter.create({
		store: conversationStreamStore,
		path,
		identity: { agentName: 'assistant', instanceId: 'agent-1' },
		producerId: 'owner',
	});
	await writer.ensureConversation({
		kind: 'root',
		conversationId: 'conversation-1',
		harness: 'default',
		session: 'default',
		affinityKey: 'conversation-1',
		createdAt: timestamp,
	});
	await submissionStore.admitDirect({
		kind: 'direct',
		submissionId: attempt.submissionId,
		agent: 'assistant',
		id: 'agent-1',
		message: { kind: 'user', body: 'Hello' },
		acceptedAt: timestamp,
	});
	await submissionStore.markSubmissionCanonicalReady(attempt.submissionId);
	await submissionStore.claimSubmission({
		...attempt,
		ownerId: 'owner',
		leaseExpiresAt: Date.now() + 30_000,
	});
	const pending = await submissionStore.reserveSubmissionSettlement(attempt, {
		recordId: settlement.id,
		record: settlement,
	});
	if (!pending) throw new Error('Expected the settlement reservation');
	return { adapter, submissionStore, conversationStreamStore, writer, pending };
}

async function settlementRecords(store: ConversationStreamStore) {
	const { batches } = await store.read(path);
	return batches.flatMap((batch) => batch.records).filter((record) => record.id === settlement.id);
}

async function expectSettled(submissionStore: AgentSubmissionStore) {
	expect(await submissionStore.getSubmission(attempt.submissionId)).toMatchObject({
		status: 'settled',
	});
}

it('settles once and keeps the writer healthy when finalizers race', async () => {
	const { adapter, submissionStore, conversationStreamStore, writer, pending } =
		await reservedSettlement();
	try {
		const results = await Promise.allSettled([
			finalizePendingSettlement(submissionStore, writer, pending),
			finalizePendingSettlement(submissionStore, writer, pending),
		]);

		expect(results.map((result) => result.status)).toEqual(['fulfilled', 'fulfilled']);
		expect(writer.failed).toBe(false);
		expect(await settlementRecords(conversationStreamStore)).toHaveLength(1);
		await expectSettled(submissionStore);
		// Later writes on the shared writer still land.
		await writer.ensureConversation({
			kind: 'root',
			conversationId: 'conversation-2',
			harness: 'default',
			session: 'other',
			affinityKey: 'conversation-2',
			createdAt: timestamp,
		});
		expect(await writer.getConversation('conversation-2')).toBeDefined();
	} finally {
		await adapter.close?.();
	}
});

it('rejects a pending settlement that conflicts with its canonical record', async () => {
	const { adapter, submissionStore, writer, pending } = await reservedSettlement();
	try {
		await finalizePendingSettlement(submissionStore, writer, pending);
		await expect(
			finalizePendingSettlement(submissionStore, writer, {
				...pending,
				record: { ...pending.record, outcome: 'failed' },
			}),
		).rejects.toThrow('Pending settlement does not match its canonical record');
		expect(writer.failed).toBe(false);
	} finally {
		await adapter.close?.();
	}
});
