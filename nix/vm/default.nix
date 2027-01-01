# Tests of `zosima switch` in virtual machines: "machine" is changed, and
# "outside" has Telegram and the user. The new systems are specialisations.
{
  lib,
  pkgs,
  zosima,
}:
let
  fake = "${lib.getExe pkgs.python3} ${./fake.py}";

  machine =
    { lib, pkgs, ... }:
    {
      # A real boot loader, because the boot default matters.
      virtualisation = {
        useBootLoader = true;
        useEFIBoot = true;
        memorySize = 1536;
        cores = 4;
      };
      boot.loader.systemd-boot.enable = true;
      boot.loader.timeout = 0;

      users.users.mjli = {
        isNormalUser = true;
        uid = 1000;
        extraGroups = [ "wheel" ];
        linger = true;
        openssh.authorizedKeys.keys = [ "ssh-ed25519 AAAATEST user" ];
      };
      security.sudo.wheelNeedsPassword = false;
      services.openssh.enable = true;

      services.postgresql = {
        enable = true;
        ensureDatabases = [ "zosima" ];
        ensureUsers = [
          {
            name = "zosima";
            ensureDBOwnership = true;
          }
          { name = "mjli"; }
        ];
        authentication = "local zosima zosima peer map=zosima";
        identMap = "zosima mjli zosima";
      };

      systemd.services.model = {
        wantedBy = [ "multi-user.target" ];
        serviceConfig.ExecStart = fake;
      };

      environment.systemPackages = [ zosima ];
      systemd.tmpfiles.rules = [
        "d /home/mjli/.config 0755 mjli users"
        "d /home/mjli/.config/zosima 0700 mjli users"
        "f /home/mjli/.config/zosima/gateway-key 0600 mjli users - key"
        "f /home/mjli/.config/zosima/telegram-token 0600 mjli users - TOKEN"
        "f /home/mjli/.config/zosima/telegram-user 0600 mjli users - 4242"
      ];
      # As on ms02.
      systemd.services.zosima = {
        wantedBy = [ "multi-user.target" ];
        wants = [ "network-online.target" ];
        after = [
          "network-online.target"
          "postgresql.service"
          "user@1000.service"
        ];
        startLimitIntervalSec = 0;
        environment = {
          PATH = lib.mkForce "/run/wrappers/bin:/run/current-system/sw/bin";
          XDG_RUNTIME_DIR = "/run/user/1000";
          ZOSIMA_TELEGRAM = "http://outside:8000";
          ZOSIMA_GATEWAY = "http://127.0.0.1:8000/v1";
          ZOSIMA_PATIENCE = "25";
          ZOSIMA_DECISION = "60";
        };
        serviceConfig = {
          User = "mjli";
          WorkingDirectory = "~";
          Environment = "ZOSIMA_DAILY=no"; # The fake model would run its text.
          ExecStart = "${lib.getExe zosima} serve";
          Restart = "always";
          RestartSec = 5;
          NotifyAccess = "main";
        };
      };

      specialisation = lib.mapAttrs (_: configuration: { inherit configuration; }) {
        # It also restarts Zosima, as a new version does.
        good = {
          environment.etc.good.text = "good";
          systemd.services.zosima.environment.NEW = "1";
        };
        # Not critical, so the model must decide.
        failing.systemd.services.failing = {
          wantedBy = [ "multi-user.target" ];
          serviceConfig.Type = "oneshot";
          script = "exit 1";
        };
        no-network.networking.interfaces.eth1.ipv4.addresses = lib.mkForce [ ];
        no-sshd.services.openssh.enable = lib.mkForce false;
        no-port.services.openssh.openFirewall = false;
        no-keys.users.users.mjli.openssh.authorizedKeys.keys = lib.mkForce [ ];
        no-sudo.security.sudo.enable = lib.mkForce false;
        no-database.services.postgresql.enable = lib.mkForce false;
        crash.systemd.services.zosima.serviceConfig.ExecStart = lib.mkForce "${pkgs.coreutils}/bin/false";
        # The old system does not repair this, only a restart does.
        lost.systemd.services.lost = {
          wantedBy = [ "multi-user.target" ];
          serviceConfig.Type = "oneshot";
          path = [
            pkgs.iptables
            pkgs.iproute2
          ];
          script = ''
            iptables -I INPUT -p tcp --dport 22 -j DROP
            ip link set eth1 down
          '';
        };
      };
    };

  outside = {
    virtualisation.memorySize = 512;
    networking.firewall.enable = false;
    systemd.services.telegram = {
      wantedBy = [ "multi-user.target" ];
      serviceConfig.ExecStart = fake;
    };
  };

  test =
    name: testScript:
    pkgs.testers.runNixOSTest {
      inherit name;
      nodes = { inherit machine outside; };
      testScript = builtins.readFile ./common.py + testScript;
    };
in
lib.mapAttrs (name: test "zosima-${name}") {
  # The whole way, through Telegram and the model.
  keep = ''
    say("zosima switch /run/current-system/specialisation/good\n" + WAIT + "\nzosima switch --keep")
    gets("ANSWER.*The new system is kept. It is system 2")
    assert running() != OLD and default() == running()
    machine.succeed("test -e /etc/good")
    print(machine.succeed("journalctl -u zosima -u zosima-switch -o cat"))

    say("/rollback")
    gets("Going to system 1")
    gets("System 1 runs now")
    assert running() == OLD and default() == OLD
    say("/rollback")
    gets("There is no earlier system")
    restart()
    assert running() == OLD
  '';

  # The model decides, or does not.
  decide = ''
    text = switch("failing")
    assert "THESE SERVICES FAILED, and did not before: failing.service" in text, text
    assert running() != OLD and default() == OLD
    assert "Another system change is running" in me("zosima switch /run/current-system", works=False)
    assert "The system change was undone" in me("zosima switch --back")
    assert running() == OLD
    me("zosima switch --keep", works=False)

  '';

  no-decision = ''
    switch("good")
    gets("Nobody confirmed the new system")
    assert running() == OLD and default() == OLD

    machine.wait_until_fails("systemctl is-active zosima-switch")
    switch("good")
    machine.crash()
    machine.start()
    ready()
    assert running() == OLD
  '';

  rollback = ''
    switch("good")
    say("/rollback")
    gets("This was requested")
    machine.wait_until_fails("systemctl is-active zosima-switch")
    assert running() == OLD and default() == OLD

    # Without PostgreSQL, Telegram sends both messages again after the restart.
    switch("good")
    me("zosima switch --keep")
    machine.succeed("systemctl stop postgresql")
    say("echo hello")
    say("/rollback")
    gets("System 1 runs now")
    machine.succeed("systemctl start postgresql.target")
    gets("ANSWER.*hello")
    outside.fail("curl -s localhost:8000/sent | grep 'no earlier system'")
    assert running() == OLD
  '';

  # A second /rollback does not bring back what the first one undid.
  undone = ''
    switch("good")
    me("zosima switch --keep")
    assert "System 1 runs now" in me("zosima switch --previous")
    switch("failing")
    assert "It is system 3" in me("zosima switch --keep")
    restart()
    assert "System 1 runs now" in me("zosima switch --previous")
    assert running() == OLD and default() == OLD
    assert "There is no earlier system" in me("zosima switch --previous", works=False)

    # The same system again is a new decision.
    switch("good")
    assert "It is system 4" in me("zosima switch --keep")
    me("zosima switch " + OLD + "/specialisation/failing")
    assert "It is system 5" in me("zosima switch --keep")
    assert "System 4 runs now" in me("zosima switch --previous")
    machine.succeed("test -e /etc/good")
    assert "System 1 runs now" in me("zosima switch --previous")
  '';

  broken-network = ''
    breaks("no-network", "Telegram")
    breaks("no-port", "SSH: ")
  '';

  broken-ssh = ''
    breaks("no-sshd", "SSH: ")
    breaks("no-keys", "Your SSH keys")
  '';

  broken-access = ''
    breaks("no-sudo", "Login and sudo")
  '';

  broken-service = ''
    breaks("no-database", "PostgreSQL")
  '';

  broken-zosima = ''
    breaks("crash", "Zosima: ")
    # What did not work before does not count.
    machine.succeed("systemctl stop model")
    text = switch("failing")
    assert "Not checked, because it did not work before: The model gateway" in text, text
    gets("so they are not checked: The model gateway")
    me("zosima switch --back")
    machine.succeed("systemctl start model")
    machine.wait_until_fails("systemctl is-active zosima-switch")

    # A platform that did not work before is no excuse for the rest of Zosima.
    outside.succeed("systemctl stop telegram")
    machine.wait_until_succeeds(
        "systemctl show zosima -p StatusText | grep 'Not working: Telegram$'"
    )
    for name, problem in [("crash", "Zosima: "), ("no-database", "PostgreSQL")]:
        text = me("zosima switch " + SYSTEMS + name, works=False)
        assert problem in text and "- Telegram" not in text, text
        assert "The system change was undone" in text, text
        assert "not everything works" not in text, text
        assert running() == OLD
        machine.wait_until_fails("systemctl is-active zosima-switch")
    assert "Not checked, because it did not work before: Telegram" in switch("good")
    me("zosima switch --back")
    outside.succeed("systemctl start telegram")
    ready()
  '';

  lost = ''
    machine.succeed("touch /run/before")
    # It ends before the restart.
    text = me("zosima switch " + SYSTEMS + "lost", works=False)
    assert "Nobody can reach the machine, so it restarts" in text, text
    machine.connected = False
    ready()
    # A restart empties /run.
    machine.fail("test -e /run/before")
    assert running() == OLD
    outside.wait_until_succeeds("nc -z machine 22")
    gets("Nobody can reach the machine, so it restarts")
  '';
}
