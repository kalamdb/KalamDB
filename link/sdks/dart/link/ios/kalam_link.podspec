Pod::Spec.new do |s|
  s.name             = 'kalam_link'
  s.version          = '0.1.3'
  s.summary          = 'KalamDB client SDK – iOS native (flutter_rust_bridge).'
  s.description      = 'Pre-built static library for the kalam_link Flutter plugin.'
  s.homepage         = 'https://github.com/kalamdb/KalamDB'
  s.license          = { :type => 'MIT', :file => '../LICENSE' }
  s.author           = { 'KalamDB' => 'info@kalamdb.com' }
  s.source           = { :path => '.' }
  s.platform         = :ios, '12.0'

  s.static_framework = true
  s.vendored_frameworks = 'kalam_link/kalam_link_dart.xcframework'

  # Both native slices are arm64. CocoaPods skips the copy entirely when
  # Xcode also requests an unsupported Intel simulator slice.
  arch = { 'ARCHS[sdk=iphonesimulator*]' => 'arm64' }
  s.pod_target_xcconfig = arch
  # FFI lookups do not produce static linker references.
  s.user_target_xcconfig = arch.merge(
    'OTHER_LDFLAGS' => '$(inherited) -Wl,-u,_frb_get_rust_content_hash'
  )
  s.source_files = 'Classes/**/*'
  s.swift_version = '5.0'
end
