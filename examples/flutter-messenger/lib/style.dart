// Keep Flutter 3.38 compatibility.
// ignore: deprecated_member_use
import 'package:flutter/material.dart';
import 'package:kalam_sync/kalam_sync.dart';
import 'generated/kalam.dart';

const ink = Color(0xff192e36),
    dark = Color(0xff073f40),
    teal = Color(0xff04665e),
    ivory = Color(0xfff2f3ed),
    pale = Color(0xff64747c),
    amber = Color(0xffffcf7c),
    mint = Color(0xff9ffdd4),
    white = Colors.white;
String label(String id) => id == 'maya' ? 'Maya' : 'Sam';

class Portrait extends StatelessWidget {
  const Portrait(this.name, this.size, {super.key});
  final String name;
  final double size;
  @override
  Widget build(BuildContext context) =>
      CustomPaint(painter: _Face(name == 'maya'), size: Size.square(size));
}

class _Face extends CustomPainter {
  const _Face(this.maya);
  final bool maya;
  @override
  void paint(Canvas c, Size size) {
    c.scale(size.width / 56);
    void dot(double x, double y, double r, int col) =>
        c.drawCircle(Offset(x, y), r, Paint()..color = Color(col));
    void fill(Path p, int col) => c.drawPath(p, Paint()..color = Color(col));
    c.clipPath(Path()..addOval(const Rect.fromLTWH(0, 0, 56, 56)));
    const hair = 0xff371f2c;
    final skin = maya ? 0xffffb989 : 0xffd58a58;
    dot(28, 28, 28, maya ? 0xffffd56f : 0xff90dddb);
    dot(26, 24, 17, hair);
    if (maya) {
      dot(13, 36, 10, hair);
      dot(39, 35, 11, hair);
      dot(25, 36, 12, hair);
    } else {
      dot(16, 14, 8, hair);
      dot(25, 11, 8, hair);
      dot(34, 13, 8, hair);
    }
    dot(28, 64, 24, maya ? 0xffe15d45 : 0xff27567a);
    fill(
      Path()
        ..moveTo(23, 33)
        ..lineTo(32, 33)
        ..lineTo(33, 43)
        ..quadraticBezierTo(27, 49, 22, 43)
        ..close(),
      skin,
    );
    dot(16, 27, 4, skin);
    dot(37, 27, 4, skin);
    fill(
      Path()
        ..moveTo(17, 23)
        ..quadraticBezierTo(27, 23, 31, 14)
        ..quadraticBezierTo(33, 20, 38, 21)
        ..quadraticBezierTo(40, 39, 28, 39)
        ..quadraticBezierTo(17, 39, 17, 23),
      skin,
    );
    dot(24, 26, 1.4, hair);
    dot(34, 26, 1.4, hair);
    c.drawPath(
      Path()
        ..moveTo(26, 32)
        ..quadraticBezierTo(30, 35, 33, 31),
      Paint()
        ..color = const Color(hair)
        ..style = PaintingStyle.stroke
        ..strokeCap = StrokeCap.round
        ..strokeWidth = 1.3,
    );
    if (maya) {
      dot(15, 31, 1.9, 0xffffdc70);
      dot(40, 31, 1.9, 0xffffdc70);
    }
  }

  @override
  bool shouldRepaint(_Face old) => old.maya != maya;
}

class Bubble extends StatelessWidget {
  const Bubble(this.row, this.mine, this.retry, {super.key});
  final KalamSyncedRow<Messages> row;
  final bool mine;
  final VoidCallback retry;
  @override
  Widget build(BuildContext context) {
    final (icon, status) = switch (row.sync.phase) {
      KalamRowSyncPhase.pending => (Icons.schedule_rounded, 'Scheduled'),
      KalamRowSyncPhase.sending ||
      KalamRowSyncPhase.awaitingServerEcho => (Icons.sync_rounded, 'Sending'),
      KalamRowSyncPhase.synced => (Icons.check_rounded, 'Sent'),
      KalamRowSyncPhase.failed => (Icons.refresh, 'Failed · Retry'),
      KalamRowSyncPhase.pendingDelete => (Icons.delete_outline, 'Removing'),
    };
    final accent = row.isSynced ? mint : amber;
    final time = TimeOfDay.fromDateTime(
      DateTime.fromMillisecondsSinceEpoch(row.value.sentMs),
    ).format(context);
    return Align(
      alignment: mine ? Alignment.centerRight : Alignment.centerLeft,
      child: Container(
        constraints: BoxConstraints(
          maxWidth: MediaQuery.sizeOf(context).width * .82,
        ),
        margin: const EdgeInsets.only(top: 12),
        padding: const EdgeInsets.fromLTRB(16, 10, 16, 9),
        decoration: BoxDecoration(
          color: mine ? teal : white,
          borderRadius: BorderRadius.only(
            topLeft: Radius.circular(mine ? 20 : 5),
            topRight: Radius.circular(mine ? 5 : 20),
            bottomLeft: const Radius.circular(20),
            bottomRight: const Radius.circular(20),
          ),
          boxShadow: const [
            BoxShadow(
              color: Color(0x10092b26),
              blurRadius: 3,
              offset: Offset(0, 1),
            ),
          ],
        ),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.end,
          children: [
            Text(
              row.value.body,
              style: TextStyle(fontSize: 17, color: mine ? white : ink),
            ),
            const SizedBox(height: 5),
            Wrap(
              crossAxisAlignment: WrapCrossAlignment.center,
              spacing: 7,
              children: [
                Text(
                  time,
                  style: TextStyle(
                    fontSize: 12,
                    color: mine ? const Color(0xffc3ded7) : pale,
                  ),
                ),
                if (mine)
                  GestureDetector(
                    onTap: row.sync.isFailed ? retry : null,
                    child: Row(
                      mainAxisSize: MainAxisSize.min,
                      children: [
                        Icon(icon, color: accent, size: 15),
                        const SizedBox(width: 3),
                        Text(
                          status,
                          style: TextStyle(
                            fontSize: 12,
                            color: accent,
                            fontWeight: FontWeight.w600,
                          ),
                        ),
                      ],
                    ),
                  ),
              ],
            ),
          ],
        ),
      ),
    );
  }
}
