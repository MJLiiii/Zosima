{
  description = "Zosima, a general agent for NixOS";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";

  outputs =
    { self, nixpkgs }:
    let
      system = "x86_64-linux";
      pkgs = nixpkgs.legacyPackages.${system};
    in
    {
      # Building the package also runs the tests.
      packages.${system}.default = pkgs.callPackage ./nix/package.nix { };
      checks.${system} = {
        default = self.packages.${system}.default;
      }
      // import ./nix/vm {
        inherit pkgs;
        inherit (pkgs) lib;
        # The package itself is tested above.
        zosima = self.packages.${system}.default.overrideAttrs { doCheck = false; };
      };

      devShells.${system}.default = pkgs.mkShell {
        packages = with pkgs; [
          cargo
          clippy
          postgresql_18 # For the tests.
          bubblewrap
          passt
          rustc
          rustfmt
        ];
      };

      formatter.${system} = pkgs.nixfmt-tree;
    };
}
