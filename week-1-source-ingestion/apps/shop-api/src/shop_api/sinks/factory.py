from shop_api.settings import Env, Settings
from shop_api.sinks.base import EventSink


def build_sink(settings: Settings) -> EventSink:
    schema = settings.contract("clickstream_event")
    if settings.env is Env.AWS:
        from shop_api.sinks.kinesis import KinesisSink

        return KinesisSink(f"{settings.project}-clickstream", settings.aws_region, schema)
    from shop_api.sinks.kafka import KafkaSink

    return KafkaSink(
        settings.kafka_bootstrap,
        settings.schema_registry_url,
        settings.clickstream_stream,
        settings.clickstream_dlq,
        schema,
    )
