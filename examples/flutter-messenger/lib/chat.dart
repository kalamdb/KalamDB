import 'dart:async';
// Keep Flutter 3.38 compatibility.
// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:kalam_sync/kalam_sync.dart';

import 'generated/kalam.dart';
import 'style.dart';

class Chat extends StatefulWidget {
  const Chat(this.db, this.user, this.logout, {super.key});
  final Kalam db;
  final String user;
  final Future<void> Function() logout;
  @override
  State<Chat> createState() => _ChatState();
}

class _ChatState extends State<Chat> with WidgetsBindingObserver {
  final composer = TextEditingController();
  late final rows = widget.db.table(KalamTables.messages).watchWithSyncState();
  late final StreamSubscription<KalamTransportConnection> network;
  StreamSubscription<List<Signals>>? events;
  Timer? heartbeat, expiry;
  bool connected = false, saving = false, active = true;
  int lastKey = 0, lastSeen = 0, lastType = 0;
  String get peer => widget.user == 'sam' ? 'maya' : 'sam';
  int get now => DateTime.now().millisecondsSinceEpoch;
  bool get online => connected && now - lastSeen < 15000;
  bool get typing => online && now - lastType < 3500;

  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addObserver(this);
    network = widget.db.transport.connectionStates.distinct().listen((state) {
      if (!mounted) return;
      setState(() {
        connected = state == KalamTransportConnection.connected;
      });
      if (connected) {
        watchSignals();
        signal('here');
      } else {
        lastSeen = lastType = 0;
        events?.cancel();
        events = null;
      }
    });
    heartbeat = Timer.periodic(
      const Duration(seconds: 5),
      (_) => signal('here'),
    );
    expiry = Timer.periodic(const Duration(seconds: 1), (_) {
      if (!mounted) return;
      if (lastType != 0 && !typing) setState(() => lastType = 0);
      if (lastSeen != 0 && !online) setState(() => lastSeen = 0);
    });
  }

  @override
  void didChangeAppLifecycleState(AppLifecycleState state) {
    active = state == AppLifecycleState.resumed;
    if (active) signal('here');
    if (state == AppLifecycleState.inactive) signal('away');
  }

  // Ephemeral signals use a direct procedure, never the durable outbox.
  Future<void> signal(String kind) async {
    if (!connected || (!active && kind != 'away')) return;
    final sent = now;
    try {
      final api = KalamFunctions(await widget.db.client);
      await api.chat.signal(
        SignalRequest(eventId: Kalam.id(), state: kind, sent: sent),
      );
    } catch (e) {
      debugPrint('Signal unavailable (${e.runtimeType})');
    }
  }

  Future<void> watchSignals() async {
    final client = await widget.db.client;
    if (!mounted || !connected || events != null) return;
    events = KalamTables.signals
        .bind(client)
        .query()
        .live()
        .listen(
          (list) {
            if (!mounted || !connected) return;
            final sorted = [...list]..sort((a, b) => a.atMs.compareTo(b.atMs));
            setState(() {
              for (final e in sorted) {
                if (e.atMs <= lastSeen ||
                    e.atMs > now + 3000 ||
                    now - e.atMs >= 15000) {
                  continue;
                }
                lastSeen = e.atMs;
                if (e.kind == 'typing') lastType = e.atMs;
                if (e.kind == 'stop' || e.kind == 'away') lastType = 0;
                if (e.kind == 'away') lastSeen = 0;
              }
            });
          },
          onError: (Object e) {
            debugPrint('Signal stream interrupted (${e.runtimeType})');
          },
          onDone: () {
            events = null;
            if (mounted && connected) {
              Future.delayed(const Duration(seconds: 2), () {
                if (mounted && connected) watchSignals();
              });
            }
          },
        );
  }

  void changed(String value) {
    if (value.isEmpty) {
      signal('stop');
      lastKey = 0;
    } else if (now - lastKey > 900) {
      lastKey = now;
      signal('typing');
    }
  }

  Future<void> submit() async {
    final text = composer.text.trim();
    if (saving || text.isEmpty) return;
    setState(() => saving = true);
    try {
      final id = Kalam.id();
      // The optimistic bubble and request commit together on this device.
      await widget.db.local.chat.sendMessage(
        SendMessageRequest(
          messageId: id,
          author: widget.user,
          content: text,
          createdMs: now,
        ),
        actionId: id,
        orderingKey: 'duet',
      );
      if (mounted) {
        composer.clear();
        changed('');
      }
    } catch (e) {
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          const SnackBar(
            content: Text('Could not save. Your draft is still here.'),
          ),
        );
      }
    } finally {
      if (mounted) setState(() => saving = false);
    }
  }

  @override
  void dispose() {
    WidgetsBinding.instance.removeObserver(this);
    heartbeat?.cancel();
    expiry?.cancel();
    network.cancel();
    events?.cancel();
    composer.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final badge = connected ? mint : amber;
    final status = !connected
        ? 'Presence unknown'
        : typing
        ? 'Typing…'
        : online
        ? 'Online'
        : 'Offline';
    return Scaffold(
      appBar: AppBar(
        backgroundColor: dark,
        foregroundColor: white,
        toolbarHeight: 80,
        titleSpacing: 15,
        title: Row(
          children: [
            Portrait(peer, 46),
            const SizedBox(width: 10),
            Expanded(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(
                    label(peer),
                    style: const TextStyle(
                      fontSize: 20,
                      fontWeight: FontWeight.bold,
                    ),
                  ),
                  Row(
                    children: [
                      Icon(
                        online ? Icons.circle : Icons.circle_outlined,
                        size: 10,
                        color: online ? mint : white,
                      ),
                      const SizedBox(width: 5),
                      Flexible(
                        child: Text(
                          status,
                          overflow: TextOverflow.ellipsis,
                          style: TextStyle(
                            fontSize: 13,
                            color: online ? mint : white,
                          ),
                        ),
                      ),
                    ],
                  ),
                ],
              ),
            ),
            Container(
              padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 7),
              decoration: BoxDecoration(
                color: connected
                    ? const Color(0xff165853)
                    : const Color(0xff59472f),
                borderRadius: BorderRadius.circular(20),
              ),
              child: Row(
                children: [
                  Icon(
                    connected
                        ? Icons.cloud_done_outlined
                        : Icons.cloud_off_rounded,
                    color: badge,
                    size: 17,
                  ),
                  const SizedBox(width: 6),
                  Text(
                    connected ? 'You’re online' : 'You’re offline',
                    style: TextStyle(
                      color: badge,
                      fontSize: 13,
                      fontWeight: FontWeight.bold,
                    ),
                  ),
                ],
              ),
            ),
          ],
        ),
        actions: [
          IconButton(
            tooltip: 'Sign out ${label(widget.user)}',
            icon: const Icon(Icons.logout, size: 19),
            onPressed: () async {
              await signal(
                'away',
              ).timeout(const Duration(seconds: 1), onTimeout: () {});
              if (mounted) await widget.logout();
            },
          ),
        ],
      ),
      body: Column(
        children: [
          Expanded(
            child: StreamBuilder<List<KalamSyncedRow<Messages>>>(
              stream: rows,
              builder: (context, snapshot) {
                if (snapshot.hasError) {
                  return const Center(child: Text('Could not read messages.'));
                }
                final items = [...?snapshot.data]
                  ..sort((a, b) {
                    final byTime = b.value.sentMs.compareTo(a.value.sentMs);
                    return byTime != 0
                        ? byTime
                        : b.value.id.compareTo(a.value.id);
                  });
                if (items.isEmpty) {
                  return Center(
                    child: Text(
                      'Send a message to ${label(peer)}',
                      style: const TextStyle(color: pale),
                    ),
                  );
                }
                return ListView.builder(
                  reverse: true,
                  padding: const EdgeInsets.fromLTRB(18, 12, 18, 20),
                  itemCount: items.length,
                  itemBuilder: (context, i) {
                    final row = items[i];
                    final day = DateTime.fromMillisecondsSinceEpoch(
                      row.value.sentMs,
                    );
                    final first =
                        i + 1 == items.length ||
                        !DateUtils.isSameDay(
                          day,
                          DateTime.fromMillisecondsSinceEpoch(
                            items[i + 1].value.sentMs,
                          ),
                        );
                    return Column(
                      children: [
                        if (first)
                          Padding(
                            padding: const EdgeInsets.only(top: 10),
                            child: Text(
                              DateUtils.isSameDay(day, DateTime.now())
                                  ? 'Today'
                                  : MaterialLocalizations.of(
                                      context,
                                    ).formatMediumDate(day),
                              style: const TextStyle(
                                color: pale,
                                fontSize: 13,
                                fontWeight: FontWeight.bold,
                              ),
                            ),
                          ),
                        Bubble(row, row.value.sender == widget.user, () {
                          final id = row.sync.actionId;
                          if (id != null) widget.db.outbox.retry(id);
                        }),
                      ],
                    );
                  },
                );
              },
            ),
          ),
          ColoredBox(
            color: white,
            child: SafeArea(
              top: false,
              child: Padding(
                padding: const EdgeInsets.symmetric(
                  horizontal: 15,
                  vertical: 11,
                ),
                child: Row(
                  children: [
                    Expanded(
                      child: TextField(
                        controller: composer,
                        onChanged: changed,
                        maxLength: 4000,
                        maxLines: 4,
                        minLines: 1,
                        readOnly: saving,
                        decoration: InputDecoration(
                          counterText: '',
                          hintText: 'Message',
                          contentPadding: const EdgeInsets.symmetric(
                            horizontal: 16,
                            vertical: 12,
                          ),
                          filled: true,
                          fillColor: const Color(0xffeff3f2),
                          border: OutlineInputBorder(
                            borderSide: BorderSide.none,
                            borderRadius: BorderRadius.circular(24),
                          ),
                        ),
                      ),
                    ),
                    const SizedBox(width: 10),
                    IconButton.filled(
                      tooltip: 'Send',
                      style: IconButton.styleFrom(
                        backgroundColor: teal,
                        minimumSize: const Size.square(46),
                      ),
                      onPressed: saving ? null : submit,
                      icon: const Icon(Icons.arrow_upward_rounded),
                    ),
                  ],
                ),
              ),
            ),
          ),
        ],
      ),
    );
  }
}
