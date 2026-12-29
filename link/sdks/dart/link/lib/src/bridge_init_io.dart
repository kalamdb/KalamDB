import 'dart:io';

import 'package:flutter_rust_bridge/flutter_rust_bridge_for_generated.dart';

import 'generated/frb_generated.dart';

Future<void> initializeBridge() => RustLib.init(
      // CocoaPods links the iOS archive into the app executable.
      externalLibrary: Platform.isIOS
          ? ExternalLibrary.process(iKnowHowToUseIt: true)
          : null,
    );
