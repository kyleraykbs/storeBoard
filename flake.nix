{
  description = "Storeboard — replicated stores across your own devices";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
  };

  outputs =
    inputs@{ self, flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];

      flake = {
        nixosModules = {
          storeboard =
            {
              config,
              lib,
              pkgs,
              ...
            }:
            import ./nix/storeboard.nix {
              inherit config lib pkgs;
              defaultPackage = self.packages.${pkgs.stdenv.hostPlatform.system}.storeboard;
            };
          default = self.nixosModules.storeboard;
        };

        homeManagerModules = {
          storeboard =
            {
              config,
              lib,
              pkgs,
              ...
            }:
            import ./nix/storeboard-hm.nix {
              inherit config lib pkgs;
              defaultPackage = self.packages.${pkgs.stdenv.hostPlatform.system}.storeboard;
            };
          default = self.homeManagerModules.storeboard;
        };
      };

      perSystem =
        {
          pkgs,
          lib,
          self',
          ...
        }:
        let
          version = "0.1.0";

          # One derivation, both binaries: nothing to wrap (the daemon speaks
          # its unix socket and nothing else so far), so the package is what
          # `go build` produced, plus the version stamped in.
          storeboard = pkgs.buildGoModule {
            pname = "storeboard";
            inherit version;
            src = lib.cleanSource ./.;
            # The program itself is stdlib-only, but the module graph has one
            # entry: golang.org/x/mobile, which gomobile's generated bindings
            # import (mobile/tools.go keeps the requirement tidy-clean).
            # Nothing in a normal build imports it — hence a vendor hash
            # rather than a committed vendor tree.
            vendorHash = "sha256-u5bQBuuoeWTpPpn1Y5tE6bY0yS6bOdgQlRT4JLv91tc=";
            subPackages = [
              "cmd/storeboard"
              "cmd/storeboardd"
            ];
            ldflags = [
              "-X codeberg.org/kyleraykbs/storeboard/internal/version.Version=${version}"
            ];
            # The tests start real daemons on real sockets and drive the CLI
            # against them; -p 1 keeps the packages from competing for the
            # same machine while the deploy builds (a loaded builder is how
            # the first timeout flake got through).
            checkPhase = ''
              runHook preCheck
              go test -p 1 ./...
              runHook postCheck
            '';
            meta = {
              description = "Replicated stores across your own devices";
              homepage = "https://codeberg.org/kyleraykbs/storeboard";
              mainProgram = "storeboard";
            };
          };
          # The desktop window (gui/): Rust, GTK 4 and libadwaita, over the
          # daemon's socket.
          storeboard-gui = pkgs.rustPlatform.buildRustPackage {
            pname = "storeboard-gui";
            inherit version;
            src = lib.cleanSource ./gui;
            cargoLock.lockFile = ./gui/Cargo.lock;
            nativeBuildInputs = with pkgs; [
              pkg-config
              wrapGAppsHook4
            ];
            buildInputs = with pkgs; [
              gtk4
              libadwaita
            ];
            postInstall = ''
              install -Dm644 ${./gui/dev.grid.Storeboard.desktop} $out/share/applications/dev.grid.Storeboard.desktop
            '';
            meta = {
              description = "Storeboard's window: stores, peers and space";
              mainProgram = "storeboard-gui";
            };
          };
        in
        {
          packages = {
            inherit storeboard storeboard-gui;
            default = storeboard;
          };

          apps = {
            storeboard = {
              type = "app";
              program = "${storeboard}/bin/storeboard";
              meta.description = "Storeboard CLI";
            };
            storeboardd = {
              type = "app";
              program = "${storeboard}/bin/storeboardd";
              meta.description = "Storeboard daemon";
            };
            default = self'.apps.storeboard;
          };

          checks = {
            inherit storeboard;

            # The window on a real daemon, a screenshot per page.
            vm-gui = pkgs.testers.runNixOSTest (
              import ./nix/tests/gui.nix {
                module = self.nixosModules.storeboard;
                gui = storeboard-gui;
              }
            );

            # The example config must stay valid against the real validator —
            # it is what the README tells people to copy.
            config-example = pkgs.runCommand "check-config-example" { nativeBuildInputs = [ storeboard ]; } ''
              storeboard --config ${./config.example.json} config check
              touch $out
            '';

            # The module's contract: enabling services.storeboard runs the
            # daemon AND installs the CLI pointed at the daemon's config.
            # Evaluated against stubbed NixOS options (the patch pattern),
            # because module files are otherwise invisible to flake check.
            module-service =
              let
                eval = lib.evalModules {
                  specialArgs = { inherit pkgs; };
                  modules = [
                    # The NixOS options storeboard.nix writes, stubbed:
                    # enough to evaluate it without a whole system.
                    (
                      { lib, ... }:
                      {
                        options = {
                          assertions = lib.mkOption {
                            type = lib.types.listOf lib.types.anything;
                            default = [ ];
                          };
                          environment.etc = lib.mkOption {
                            type = lib.types.attrsOf lib.types.anything;
                            default = { };
                          };
                          environment.systemPackages = lib.mkOption {
                            type = lib.types.listOf lib.types.package;
                            default = [ ];
                          };
                          environment.variables = lib.mkOption {
                            type = lib.types.attrsOf lib.types.str;
                            default = { };
                          };
                          systemd.services = lib.mkOption {
                            type = lib.types.attrsOf lib.types.anything;
                            default = { };
                          };
                          systemd.tmpfiles.rules = lib.mkOption {
                            type = lib.types.listOf lib.types.str;
                            default = [ ];
                          };
                          users.groups = lib.mkOption {
                            type = lib.types.attrsOf lib.types.anything;
                            default = { };
                          };
                          users.users = lib.mkOption {
                            type = lib.types.attrsOf lib.types.anything;
                            default = { };
                          };
                        };
                      }
                    )
                    (
                      {
                        config,
                        lib,
                        pkgs,
                        ...
                      }:
                      import ./nix/storeboard.nix {
                        inherit config lib pkgs;
                        defaultPackage = storeboard;
                      }
                    )
                    {
                      config.services.storeboard = {
                        enable = true;
                        peer = "laptop";
                        root = "/srv/storeboard";
                        peers = {
                          laptop.endpoints = [ "192.168.1.10:4242" ];
                          desktop.endpoints = [ "192.168.1.11:4242" ];
                        };
                        groups.family.peers = [
                          "laptop"
                          "desktop"
                        ];
                        cache = {
                          maxBytes = 64 * 1024 * 1024;
                          idle = "30s";
                        };
                        stores = {
                          photos = {
                            group = "family";
                            symlinks = [ "/home/kyle/Pictures" ];
                          };
                          # Stream one store instead of replicating it.
                          archive = {
                            group = "family";
                            sync = "stream";
                          };
                        };
                      };
                    }
                  ];
                };

                cfg = eval.config;

                problems = lib.filter (p: p != null) [
                  (
                    if lib.elem storeboard cfg.environment.systemPackages then
                      null
                    else
                      "the CLI is not installed by the module"
                  )
                  (
                    let
                      v = cfg.environment.variables.STOREBOARD_CONFIG or null;
                      etc = cfg.environment.etc."storeboard/config.json".source or null;
                    in
                    if v != null && etc != null && v == toString etc then
                      null
                    else
                      "STOREBOARD_CONFIG does not point at the daemon's config"
                  )
                  (
                    if cfg.systemd.services.storeboard.serviceConfig.ExecStart or null != null then
                      null
                    else
                      "no daemon unit"
                  )
                  (
                    if cfg.systemd.services.storeboard.environment.GOMEMLIMIT or null == "1GiB" then
                      null
                    else
                      "the daemon has no default memory limit"
                  )
                  (if lib.all (a: a.assertion) cfg.assertions then null else "an assertion failed")
                ];
              in
              if problems == [ ] then
                pkgs.runCommand "check-module-service" { } "touch $out"
              else
                throw "services.storeboard: ${lib.concatStringsSep "; " problems}";
          };

          formatter = pkgs.nixfmt;

          devShells.default = pkgs.mkShell {
            packages = with pkgs; [
              go
              gopls
              gotools
              go-tools
              golangci-lint
              delve

              gcc

              # Every JSON surface is jq-shaped from day one.
              jq
            ];

            shellHook = ''
              export GOPATH="$PWD/.go"
              export PATH="$GOPATH/bin:$PATH"
            '';
          };
        };
    };
}
