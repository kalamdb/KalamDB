// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:kalam_sync/kalam_sync.dart';

/// Pass the generated table and row accessors from the app. Recreate this
/// widget with a new key when switching accounts.
class ShoppingList<T> extends StatefulWidget {
  const ShoppingList({
    required this.items,
    required this.label,
    required this.create,
    required this.checked,
    required this.toggle,
    super.key,
  });
  final KalamTableBinding<T> items;
  final String Function(T) label;
  final T Function(String id, String name) create;
  final bool Function(T) checked;
  final T Function(T, bool) toggle;

  @override
  State<ShoppingList<T>> createState() => _ShoppingListState<T>();
}

class _ShoppingListState<T> extends State<ShoppingList<T>> {
  late final rows = widget.items.watchLiveWithSyncState();
  final name = TextEditingController();

  @override
  void dispose() {
    name.dispose();
    super.dispose();
  }

  Future<void> save(Future<KalamActionRecord> Function() write) async {
    try {
      await write();
    } catch (_) {
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          const SnackBar(content: Text('Could not save this edit locally.')),
        );
      }
    }
  }

  @override
  Widget build(BuildContext context) => Scaffold(
    appBar: AppBar(title: const Text('Shopping list')),
    body: Column(
      children: [
        TextField(
          controller: name,
          decoration: const InputDecoration(labelText: 'Add an item'),
          onSubmitted: (value) async {
            final text = value.trim();
            if (text.isEmpty) return;
            await save(() async {
              final action = await widget.items.insert(
                widget.create(Kalam.id(), text),
              );
              if (mounted && name.text == value) name.clear();
              return action;
            });
          },
        ),
        Expanded(
          child: StreamBuilder<List<KalamSyncedRow<T>>>(
            stream: rows,
            builder: (context, snapshot) {
              if (snapshot.hasError) {
                return const Text('Could not read the list.');
              }
              final entries = snapshot.data;
              if (entries == null) {
                return const Center(child: CircularProgressIndicator());
              }
              return ListView.builder(
                itemCount: entries.length,
                itemBuilder: (context, index) {
                  final row = entries[index];
                  return CheckboxListTile(
                    title: Text(widget.label(row.value)),
                    subtitle: Text(row.sync.phase.name),
                    value: widget.checked(row.value),
                    onChanged: row.sync.isFailed
                        ? null
                        : (next) => save(
                            () => widget.items.patch(
                              row.value,
                              widget.toggle(row.value, next!),
                            ),
                          ),
                  );
                },
              );
            },
          ),
        ),
      ],
    ),
  );
}
