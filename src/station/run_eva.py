from station.runner import run_cli


def main():
    from station.prototypes.eva.prototype import EvaPrototype

    return run_cli(
        prog_name="station.run_eva",
        default_type="subscription",
        prototype_class=EvaPrototype,
        prototype_kind="eva",
    )


if __name__ == "__main__":
    raise SystemExit(main())
