"""Live hourly event consumer (group ``depi-events-hourly``)."""

from depi_project.streaming.hourly_consumer import run


def main():
    run(state_name="consumer", group_id="depi-events-hourly")


if __name__ == "__main__":
    main()
