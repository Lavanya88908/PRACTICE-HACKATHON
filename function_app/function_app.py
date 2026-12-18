"""Azure Functions Python v2 entry point for ChronosLedger."""

import logging

import azure.functions as func

try:
    from .orchestrator import process_service_bus_message
except ImportError:
    from orchestrator import process_service_bus_message

app = func.FunctionApp()


@app.function_name(name="chronos_process_batch")
@app.service_bus_queue_trigger(
    arg_name="msg",
    queue_name="%PROCESSING_QUEUE%",
    connection="SERVICEBUS_CONNECTION",
)
def chronos_process_batch(msg: func.ServiceBusMessage) -> None:
    """Trigger Silver and Gold processing from a queued Bronze manifest BlobCreated event."""
    logging.getLogger("chronosledger").setLevel(logging.INFO)
    delivery_count = getattr(msg, "delivery_count", None) or 1
    process_service_bus_message(
        msg.get_body(),
        message_id=getattr(msg, "message_id", None),
        delivery_count=int(delivery_count),
    )
