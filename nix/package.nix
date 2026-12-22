{
  lib,
  rustPlatform,
  bash,
  bubblewrap,
  makeWrapper,
  passt,
  postgresql_18,
  util-linux,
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
    bubblewrap
    postgresql_18
    util-linux
  ];
  # The tools need these, also when the service has a short PATH.
  postInstall = ''
    wrapProgram $out/bin/zosima --suffix PATH : ${
      lib.makeBinPath [
        bash
        bubblewrap
        passt
      ]
    }
  '';

  meta.mainProgram = "zosima";
}
