# --- Standard Library Imports ---
from typing import Any, Optional

# --- Internal Framework Imports ---
from app.extension.target_systems.default_actuation_error_handling_logic import DefaultActuationErrorHandlingLogic


class ICActuationErrorHandlingLogic(DefaultActuationErrorHandlingLogic):
    """Actuation Error Handling Logic of the i-charging Target System.

    It retries like the default logic (3 attempts, 1 second apart), but does not take the answers as errors:
    the API of i-charging does not say that a "setlimit" request is answered, so an error is only an exception of the
    Output Handler (e.g., the connection to the broker is lost). If i-charging starts to answer the requests, the
    format of its answers (e.g., {"error": 3, "description": "..."}) is analysed here, in 'find_error'.
    """

    def find_error(self, response: Any) -> Optional[Any]:
        """Takes no answer as an error (see the class).

        Args:
            response (Any): What the Output Handler returned.

        Returns:
            Optional[Any]: Always None.
        """
        return None
