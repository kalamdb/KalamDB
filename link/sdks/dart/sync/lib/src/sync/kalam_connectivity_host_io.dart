import 'dart:io';

/// True only on a real Android or iOS process.
///
/// Flutter reports Android as the target platform whenever FLUTTER_TEST is
/// set, including desktop VM tests. Connectivity is a system channel, so the
/// host OS decides.
bool get hostHasNativeConnectivityPlugin =>
    Platform.isAndroid || Platform.isIOS;
