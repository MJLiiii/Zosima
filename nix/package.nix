{
  lib,
  rustPlatform,
  bash,
  makeWrapper,
  postgresql_18,
}:
rustPlatform.buildRustPackage {
  pname = "zosima";
  version = "0.1.0";

  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../src
      ../tests
    ];
  };
  cargoLock.lockFile = ../Cargo.lock;

  nativeBuildInputs = [ makeWrapper ];
  # The tests start their own database.
  nativeCheckInputs = [
    bash
    postgresql_18
  ];
  # The shell tool needs bash, also when the service has a short PATH.
  postInstall = ''
    wrapProgram $out/bin/zosima --suffix PATH : ${lib.makeBinPath [ bash ]}
  '';

  meta.mainProgram = "zosima";
}
