import 'dart:async';
import 'dart:io';
// Keep Flutter 3.38 compatibility.
// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:kalam_sync/kalam_sync.dart';
import 'package:shared_preferences/shared_preferences.dart';

import 'chat.dart';
import 'generated/kalam.dart';
import 'style.dart';

// Public, disposable accounts for the local demo only.
const demo = {'maya': 'MayaDemo2026!', 'sam': 'SamDemo2026!'};
final url = const String.fromEnvironment('KALAM_URL').isNotEmpty
    ? const String.fromEnvironment('KALAM_URL')
    : Platform.isAndroid
    ? 'http://10.0.2.2:2900'
    : 'http://localhost:2900';

void main() => runApp(
  MaterialApp(
    debugShowCheckedModeBanner: false,
    title: 'Kalam Chat',
    theme: ThemeData(
      colorScheme: ColorScheme.fromSeed(seedColor: teal),
      scaffoldBackgroundColor: ivory,
    ),
    home: const Login(),
  ),
);

class Login extends StatefulWidget {
  const Login({super.key});
  @override
  State<Login> createState() => _LoginState();
}

class _LoginState extends State<Login> {
  final username = TextEditingController();
  final password = TextEditingController();
  final prefs = SharedPreferencesAsync();
  String get key => 'last-demo-user:$url';
  Kalam? session;
  String user = '';
  bool busy = true;
  String? error;
  @override
  void initState() {
    super.initState();
    restore();
  }

  Future<void> restore() async {
    final last = await prefs.getString(key);
    if (!mounted) return;
    choose(last ?? (Platform.isAndroid ? 'sam' : 'maya'));
    if (last != null && demo.containsKey(last)) {
      await open(restoring: true);
    } else {
      setState(() => busy = false);
    }
  }

  void choose(String id) {
    username.text = id;
    password.text = demo[id]!;
    setState(() => error = null);
  }

  Future<void> open({bool restoring = false}) async {
    if (busy && !restoring) return;
    setState(() {
      busy = true;
      error = null;
    });
    final id = username.text.trim().toLowerCase();
    final secret = password.text;
    Future<Auth> credentials() async => Auth.basic(id, secret);
    try {
      if (secret != demo[id]) throw const FormatException();
      // Verify new logins online. A previous session can reopen SQLite offline.
      if (!restoring) {
        final client = await KalamClient.connect(
          url: url,
          authProvider: credentials,
          wsLazyConnect: true,
        );
        try {
          final result = await client.query('SELECT CURRENT_USER AS account');
          if (result.error != null ||
              result.rows.single['account']?.asString() != id) {
            throw const FormatException();
          }
        } finally {
          await client.dispose();
        }
      }
      final db = await kalamSchema.open(
        url: url,
        namespace: 'chat',
        subject: id,
        authProvider: credentials,
        syncTables: [KalamTables.messages],
        keepaliveInterval: const Duration(seconds: 4),
      );
      if (!mounted) {
        await db.dispose();
        return;
      }
      user = id;
      session = db;
      await prefs.setString(key, id);
    } catch (e) {
      error = e is FormatException
          ? 'Check your username and password.'
          : 'Could not open chat. Is KalamDB running?';
      debugPrint('Chat login failed (${e.runtimeType})');
    } finally {
      if (mounted) setState(() => busy = false);
    }
  }

  Future<void> logout() async {
    final old = session;
    setState(() {
      session = null;
      busy = true;
    });
    await prefs.remove(key);
    await old?.dispose();
    if (mounted) setState(() => busy = false);
  }

  @override
  void dispose() {
    username.dispose();
    password.dispose();
    unawaited(session?.dispose());
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final db = session;
    if (db != null) return KalamScope(kalam: db, child: Chat(db, user, logout));
    return Scaffold(
      body: SafeArea(
        child: Center(
          child: SingleChildScrollView(
            padding: const EdgeInsets.all(26),
            child: ConstrainedBox(
              constraints: const BoxConstraints(maxWidth: 400),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.stretch,
                children: [
                  const Align(
                    alignment: Alignment.centerLeft,
                    child: CircleAvatar(
                      radius: 30,
                      backgroundColor: dark,
                      child: Icon(
                        Icons.chat_bubble_rounded,
                        color: mint,
                        size: 29,
                      ),
                    ),
                  ),
                  const SizedBox(height: 22),
                  const Text(
                    'Kalam Chat',
                    style: TextStyle(
                      fontSize: 34,
                      fontWeight: FontWeight.w800,
                      color: dark,
                    ),
                  ),
                  const Text(
                    'Choose a demo account on each phone.',
                    style: TextStyle(color: ink, fontSize: 16),
                  ),
                  const SizedBox(height: 28),
                  Row(
                    children: [
                      for (final name in demo.keys)
                        Expanded(
                          child: TextButton.icon(
                            onPressed: busy ? null : () => choose(name),
                            icon: Portrait(name, 34),
                            label: Text(label(name)),
                          ),
                        ),
                    ],
                  ),
                  const SizedBox(height: 16),
                  for (final field in [username, password])
                    Padding(
                      padding: const EdgeInsets.only(bottom: 14),
                      child: TextField(
                        enabled: !busy,
                        controller: field,
                        obscureText: field == password,
                        autocorrect: false,
                        onSubmitted: field == password ? (_) => open() : null,
                        decoration: InputDecoration(
                          labelText: field == username
                              ? 'Username'
                              : 'Password',
                          filled: true,
                          fillColor: Colors.white,
                          border: OutlineInputBorder(
                            borderSide: BorderSide.none,
                            borderRadius: BorderRadius.circular(16),
                          ),
                        ),
                      ),
                    ),
                  if (error != null)
                    Text(error!, style: const TextStyle(color: Colors.red)),
                  FilledButton(
                    onPressed: busy ? null : open,
                    style: FilledButton.styleFrom(
                      backgroundColor: teal,
                      padding: const EdgeInsets.all(16),
                    ),
                    child: Text(busy ? 'Opening…' : 'Sign in'),
                  ),
                ],
              ),
            ),
          ),
        ),
      ),
    );
  }
}
