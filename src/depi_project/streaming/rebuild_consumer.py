"""Rebuild hourly event consumer (group ``depi-events-hourly-rebuild``)."""

from depi_project.streaming.hourly_consumer import run


def main():
    run(state_name="consumer_rebuild", group_id="depi-events-hourly-rebuild")


if __name__ == "__main__":
    main()
