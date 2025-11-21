import warnings
from typing import Literal, Union

from kloppy.config import get_config
from kloppy.infra.serializers.event.impect import (
    ImpectDeserializer,
    ImpectInputs,
)
from kloppy.domain import EventDataset, EventFactory, List, Optional
from kloppy.infra.serializers.event.impect.transformer import (
    ImpectRawEventTransformer,
)
from kloppy.io import open_as_file, FileLike, Source


class ImpectEventDataset(EventDataset):
    """Custom EventDataset for Impect that automatically includes additional_columns in to_df()."""

    def to_df(
        self,
        *columns,
        engine: Optional[Union[Literal["polars"],
                               Literal["pandas"], Literal["pandas[pyarrow]"]]] = None,
        **named_columns,
    ):
        """Override to_df to automatically include Impect additional_columns if present."""
        # Check if additional_columns are stored
        if (
            self.metadata.attributes
            and "impect_additional_columns" in self.metadata.attributes
        ):
            # Get the transformer for stored additional_columns
            transformer = get_raw_event_transformer(self)

            # If transformer has field paths, include it automatically
            if transformer.field_paths:
                # Check if transformer is already in columns
                has_transformer = any(
                    col is transformer
                    or (
                        callable(col)
                        and hasattr(col, "field_paths")
                        and col.field_paths == transformer.field_paths
                    )
                    for col in columns
                )

                if not has_transformer:
                    # Always add the transformer when additional_columns are specified
                    # If no columns specified, use "*" to get all defaults + transformer
                    if not columns:
                        columns = ("*", transformer)
                    else:
                        # Add transformer to existing columns/transformers
                        columns = tuple(list(columns) + [transformer])

        # Call parent to_df with potentially modified columns
        return super().to_df(*columns, engine=engine, **named_columns)


def load(
    event_data: FileLike,
    lineup_data: FileLike,
    squads_data: Optional[FileLike] = None,
    players_data: Optional[FileLike] = None,
    event_types: Optional[List[str]] = None,
    coordinates: Optional[str] = None,
    event_factory: Optional[EventFactory] = None,
) -> EventDataset:
    """
    Load Impect event data into a [`EventDataset`][kloppy.domain.models.event.EventDataset]

    Args:
        event_data: JSON feed with the raw event data of a game.
        lineup_data: JSON feed with the corresponding lineup information of the game.
        squads_data: Optional JSON feed with squad information for team names.
        players_data: Optional JSON feed with player information for player names.
        event_types: A list of event types to load. When set, only the specified event types will be loaded.
        coordinates: The coordinate system to use. Defaults to "impect". See [`kloppy.domain.models.common.Provider`][kloppy.domain.models.common.Provider] for available options.
        event_factory: A custom event factory. When set, the factory is used to create event instances.

    Returns:
        The parsed event data.
    """
    deserializer = ImpectDeserializer(
        event_types=event_types,
        coordinate_system=coordinates,
        event_factory=event_factory or get_config("event_factory"),
    )
    with open_as_file(event_data) as event_data_fp, open_as_file(
        lineup_data
    ) as lineup_data_fp, open_as_file(
        Source.create(squads_data, optional=True)
    ) as squads_data_fp, open_as_file(
        Source.create(players_data, optional=True)
    ) as players_data_fp:
        return deserializer.deserialize(
            inputs=ImpectInputs(
                event_data=event_data_fp,
                meta_data=lineup_data_fp,
                squads_data=squads_data_fp,
                players_data=players_data_fp,
            )
        )


def load_open_data(
    match_id: Union[str, int] = "122838",
    competition_id: Union[str, int] = "743",
    event_types: Optional[List[str]] = None,
    coordinates: Optional[str] = None,
    event_factory: Optional[EventFactory] = None,
    additional_columns: Optional[List[str]] = None,
) -> EventDataset:
    """
    Load Impect open data.

    This function loads event data directly from the ImpectAPI open-data
    GitHub repository.

    Parameters:
        match_id: The id of the match to load data for. Defaults to "122838".
        competition_id: The competition id to load squad and player names from. Defaults to "743".
        event_types: A list of event types to load.
        coordinates: The coordinate system to use.
        event_factory: A custom event factory.
        additional_columns: Optional list of field paths to extract from raw_event.
            Field paths use dot notation (e.g., "start.packingZone", "end.pitchPosition").
            These fields will be available when calling to_df() with the returned transformer.

    Returns:
        The parsed event data.

    Examples:
        >>> from kloppy import impect
        >>> dataset = impect.load_open_data(match_id="122838")
        >>> df = dataset.to_df(engine="pandas")

        To extract additional fields from raw_event:
        >>> dataset = impect.load_open_data(
        ...     match_id="122838",
        ...     additional_columns=["start.packingZone", "start.pitchPosition", 
        ...                         "end.packingZone", "end.pitchPosition"]
        ... )
        >>> # Additional columns are automatically included in to_df()
        >>> df = dataset.to_df(engine="pandas")
    """

    warnings.warn(
        "\n\nYou are about to use IMPECT public data."
        "\nBy using this data, you are agreeing to the user agreement. "
        "\nThe user agreement can be found here: https://github.com/ImpectAPI/open-data/blob/main/LICENSE.pdf"
        "\n"
    )

    base_url = (
        "https://raw.githubusercontent.com/ImpectAPI/open-data/main/data"
    )

    dataset = load(
        event_data=f"{base_url}/events/events_{match_id}.json",
        lineup_data=f"{base_url}/lineups/lineups_{match_id}.json",
        squads_data=f"{base_url}/squads/squads_{competition_id}.json",
        players_data=f"{base_url}/players/players_{competition_id}.json",
        event_types=event_types,
        coordinates=coordinates,
        event_factory=event_factory,
    )

    # If additional_columns are provided, wrap in ImpectEventDataset
    if additional_columns:
        dataset.metadata.attributes["impect_additional_columns"] = additional_columns
        # Create new ImpectEventDataset instance with same data
        dataset = ImpectEventDataset(
            metadata=dataset.metadata,
            records=dataset.records,
        )

    return dataset


def get_raw_event_transformer(
    dataset: EventDataset,
    additional_columns: Optional[List[str]] = None
) -> ImpectRawEventTransformer:
    """
    Get a transformer to extract additional fields from Impect raw_event data.

    This helper function creates a transformer that extracts specified fields
    from the raw_event JSON structure. If additional_columns is not provided,
    it will use the columns specified when loading the dataset.

    Args:
        dataset: The Impect EventDataset.
        additional_columns: Optional list of field paths to extract from raw_event.
            If not provided, uses columns from dataset.metadata.attributes.
            Field paths use dot notation (e.g., "start.packingZone", "end.pitchPosition").

    Returns:
        An ImpectRawEventTransformer instance that can be passed to to_df().

    Examples:
        >>> from kloppy import impect
        >>> dataset = impect.load_open_data(
        ...     match_id="122838",
        ...     additional_columns=["start.packingZone", "end.pitchPosition"]
        ... )
        >>> # Additional columns are automatically included in to_df()
        >>> df = dataset.to_df(engine="pandas")

        Or specify columns at transformer creation time (for manual use):
        >>> dataset = impect.load_open_data(match_id="122838")
        >>> transformer = impect.get_raw_event_transformer(
        ...     dataset,
        ...     additional_columns=["start.packingZone", "end.pitchPosition"]
        ... )
        >>> # Use "*" to get all default columns plus transformer columns
        >>> df = dataset.to_df("*", transformer)
    """
    if additional_columns is None:
        # Try to get from dataset metadata
        if (
            dataset.metadata.attributes
            and "impect_additional_columns" in dataset.metadata.attributes
        ):
            additional_columns = dataset.metadata.attributes["impect_additional_columns"]
        else:
            additional_columns = []

    return ImpectRawEventTransformer(additional_columns)
