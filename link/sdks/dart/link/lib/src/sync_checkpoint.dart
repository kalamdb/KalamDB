import 'version_id.dart';

/// Save this receipt atomically with the SQL result at the ready boundary.
final class SyncCheckpoint {
  const SyncCheckpoint({required this.token, this.from, this.versionDomain});

  final String token;
  final VersionId? from;
  final Map<String, dynamic>? versionDomain;

  Map<String, dynamic> toJson() => {
        'sync_token': token,
        if (from != null) 'from': from.toString(),
        if (versionDomain != null) 'version_domain': versionDomain,
      };

  factory SyncCheckpoint.fromJson(Map<String, dynamic> json) => SyncCheckpoint(
        token: json['sync_token'] as String,
        from: json['from'] == null
            ? null
            : VersionId(int.parse(json['from'] as String)),
        versionDomain: json['version_domain'] as Map<String, dynamic>?,
      );
}
