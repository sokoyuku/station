from station.runner import run_cli


def main():
    from station.prototypes.lia.prototype import LiaPrototype

    return run_cli(
        prog_name="station.run_lia",
        default_type="subscription",
        prototype_class=LiaPrototype,
        prototype_kind="lia",
    )


if __name__ == "__main__":
    raise SystemExit(main())
