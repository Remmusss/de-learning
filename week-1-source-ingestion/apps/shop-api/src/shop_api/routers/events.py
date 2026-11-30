from fastapi import APIRouter, Request, status

from shop_api.schemas import EventAck, EventBatch

router = APIRouter(tags=["events"])


@router.post("/events", response_model=EventAck, status_code=status.HTTP_202_ACCEPTED)
def ingest(batch: EventBatch, request: Request) -> EventAck:
    request.app.state.sink.send_batch([(e.session_id, e.to_record()) for e in batch.events])
    return EventAck(accepted=len(batch.events))
