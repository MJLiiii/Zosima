import shlex

ME = "runuser -l mjli -c "
SYSTEMS = "/run/current-system/specialisation/"
WAIT = "until grep -q ^waiting /run/zosima-switch; do sleep 1; done"


def running():
    return machine.succeed("readlink -f /run/current-system").strip()


def default():
    return machine.succeed("readlink -f /nix/var/nix/profiles/system").strip()


def ready():
    machine.wait_until_succeeds("systemctl show zosima -p StatusText | grep Ready")


def restart():
    machine.succeed("sync")
    machine.crash()
    machine.start()
    ready()


def say(text):
    outside.succeed("curl -sf localhost:8000/say --data-binary " + shlex.quote(text))


def gets(text):
    outside.wait_until_succeeds(
        "curl -sf localhost:8000/sent | tr '\\n' ' ' | grep -- " + shlex.quote(text), 120
    )


def me(command, works=True):
    """Runs this as the user, with the settings of the service."""
    settings = machine.succeed("systemctl show zosima -p Environment --value").split()
    settings = [s for s in settings if s.startswith("ZOSIMA_")]
    command = ME + shlex.quote(" ".join(["env", *settings, command])) + " 2>&1"
    return machine.succeed(command) if works else machine.fail(command)


def switch(name):
    """Tries a system, which must work."""
    text = me("zosima switch " + SYSTEMS + name)
    print(text)
    return text


def breaks(name, problem):
    """Tries a system that must be rolled back because of this problem."""
    with subtest(name):
        text = me("zosima switch " + SYSTEMS + name, works=False)
        print(text)
        assert problem in text, text
        assert "The system change was undone" in text, text
        assert "not everything works" not in text, text
        assert running() == OLD and default() == OLD
        machine.wait_until_fails("systemctl is-active zosima-switch")
        ready()


outside.start()
machine.start(allow_reboot=True)
outside.wait_for_open_port(8000)
ready()
OLD = running()
