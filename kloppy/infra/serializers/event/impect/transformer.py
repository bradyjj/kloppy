from typing import Any, Dict, List, Optional

from kloppy.domain import Event
from kloppy.domain.services.transformers.attribute import EventAttributeTransformer


class ImpectRawEventTransformer(EventAttributeTransformer):
    """Transformer to extract additional fields from Impect raw_event data.

    This transformer allows extracting nested fields from the raw_event JSON
    structure. Field paths use dot notation (e.g., "start.packingZone").

    Args:
        field_paths: List of field paths to extract from raw_event.
            Paths use dot notation to access nested fields.
            Example: ["start.packingZone", "end.pitchPosition"]

    Examples:
        >>> from kloppy import impect
        >>> from kloppy.infra.serializers.event.impect.transformer import ImpectRawEventTransformer
        >>> 
        >>> # When using load_open_data with additional_columns, they're automatically included
        >>> dataset = impect.load_open_data(
        ...     match_id="122838",
        ...     additional_columns=["start.packingZone", "start.pitchPosition"]
        ... )
        >>> df = dataset.to_df(engine="pandas")
        >>> 
        >>> # For manual transformer creation, use with "*" to include defaults
        >>> transformer = ImpectRawEventTransformer([
        ...     "start.packingZone",
        ...     "start.pitchPosition"
        ... ])
        >>> df = dataset.to_df("*", transformer)
    """

    def __init__(self, field_paths: List[str]):
        self.field_paths = field_paths

    def __call__(self, event: Event) -> Dict[str, Any]:
        """Extract fields from raw_event based on field paths."""
        result = {}

        if not event.raw_event or not isinstance(event.raw_event, dict):
            # Return None for all fields if raw_event is not available
            for path in self.field_paths:
                result[_path_to_column_name(path)] = None
            return result

        raw_event = event.raw_event

        for path in self.field_paths:
            column_name = _path_to_column_name(path)
            value = _extract_nested_value(raw_event, path)
            result[column_name] = value

        return result


def _extract_nested_value(data: Dict[str, Any], path: str) -> Any:
    """Extract a nested value from a dictionary using dot notation."""
    keys = path.split(".")
    current = data

    for key in keys:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
        if current is None:
            return None

    return current


def _path_to_column_name(path: str) -> str:
    """Convert a field path to a column name.

    Examples:
        "start.packingZone" -> "start_packing_zone"
        "end.pitchPosition" -> "end_pitch_position"
    """
    # Replace dots with underscores and convert camelCase to snake_case
    parts = path.split(".")
    column_parts = []

    for part in parts:
        # Convert camelCase to snake_case
        snake_case = ""
        for i, char in enumerate(part):
            if char.isupper() and i > 0:
                snake_case += "_"
            snake_case += char.lower()
        column_parts.append(snake_case)

    return "_".join(column_parts)
