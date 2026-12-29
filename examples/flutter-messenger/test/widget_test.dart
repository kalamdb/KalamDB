import 'package:chat/generated/kalam.dart';
import 'package:chat/style.dart';
// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/kalam_sync.dart';

void main() {
  testWidgets(
    'One bubble follows its offline send through server confirmation',
    (tester) async {
      const message = Messages(
        id: 'm',
        body: 'Hello',
        sender: 'maya',
        recipient: 'sam',
        sentMs: 1,
      );
      for (final entry in {
        KalamRowSyncPhase.pending: 'Scheduled',
        KalamRowSyncPhase.sending: 'Sending',
        KalamRowSyncPhase.synced: 'Sent',
        KalamRowSyncPhase.failed: 'Failed · Retry',
      }.entries) {
        final row = KalamSyncedRow(
          value: message,
          sync: KalamRowSyncState(phase: entry.key),
        );
        await tester.pumpWidget(
          MaterialApp(home: Scaffold(body: Bubble(row, true, () {}))),
        );
        expect(find.text('Hello'), findsOneWidget);
        expect(find.text(entry.value), findsOneWidget);
      }
    },
  );
}
