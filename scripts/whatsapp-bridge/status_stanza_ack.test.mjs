/**
 * Regression lock for the top-level <status> ack.
 *
 * WhatsApp delivers contacts' status updates to a growing set of accounts as a `<status>` stanza
 * instead of `<message from="status@broadcast">`. Baileys 7.x registers no CB:status handler, so
 * the stanza goes unacked; the server withholds new inbound messages on the session and drops the
 * stream ~50 minutes after connect, naming the missing `ack class="status"`. The bridge therefore
 * must ack it itself (WhiskeySockets/Baileys#2858, fix #2883).
 */

import test from 'node:test';
import assert from 'node:assert/strict';

import { buildStatusStanzaAck } from './bridge_helpers.js';

test('a top-level <status> media stanza is acked as class="status" with its type', () => {
  const ack = buildStatusStanzaAck({
    tag: 'status',
    attrs: { id: '3A20DEADBEEF', from: '15551234567@s.whatsapp.net', type: 'media', t: '1760000000' },
  });
  assert.deepEqual(ack, {
    tag: 'ack',
    attrs: { id: '3A20DEADBEEF', to: '15551234567@s.whatsapp.net', class: 'status', type: 'media' },
  });
});

test('a text status keeps type="text" and carries the participant when present', () => {
  const ack = buildStatusStanzaAck({
    tag: 'status',
    attrs: { id: 'AC1122', from: '15551234567@s.whatsapp.net', type: 'text', participant: '150190828855434@lid' },
  });
  assert.equal(ack.attrs.class, 'status');
  assert.equal(ack.attrs.type, 'text');
  assert.equal(ack.attrs.participant, '150190828855434@lid');
  assert.equal(ack.attrs.to, '15551234567@s.whatsapp.net');
});

test('a stanza without id or from is not ackable', () => {
  assert.equal(buildStatusStanzaAck({ tag: 'status', attrs: { type: 'media' } }), null);
  assert.equal(buildStatusStanzaAck({ tag: 'status', attrs: { id: 'X' } }), null);
  assert.equal(buildStatusStanzaAck(undefined), null);
});
