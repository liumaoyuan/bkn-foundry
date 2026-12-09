# Copyright openbkn.ai
#
# Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.


class IngestionCancelled(RuntimeError):
    """Raised when an ingestion run is cooperatively cancelled."""
