import 'dart:io';

import 'package:flutter_rust_bridge/flutter_rust_bridge_for_generated.dart';
import 'package:kalam_link/src/generated/frb_generated.dart';

Future<void> initializeTestBridge() => RustLib.init(
      externalLibrary: ExternalLibrary.open(
          Platform.environment['KALAM_LINK_TEST_LIBRARY']!),
    );
