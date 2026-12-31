"""Read-only metadata adapters for the local development API."""

import asyncio

from devtools.config import DATASET, LOCATION, PROJECT, SUBSCRIPTION, TABLE, TOPIC
from devtools.schemas import GCPStatus, PubSubStatus


class GoogleCloudOperations:
    """No SDK clients are constructed until an authenticated endpoint invokes a method."""

    def _pubsub_status(self) -> PubSubStatus:
        from google.cloud import pubsub_v1

        topic_name = f"projects/{PROJECT}/topics/{TOPIC}"
        subscription_name = f"projects/{PROJECT}/subscriptions/{SUBSCRIPTION}"
        publisher = pubsub_v1.PublisherClient()
        subscriber = pubsub_v1.SubscriberClient()
        try:
            topic = publisher.get_topic(request={"topic": topic_name}, retry=None, timeout=10)
            subscription = subscriber.get_subscription(
                request={"subscription": subscription_name},
                retry=None,
                timeout=10,
            )
            attached = list(
                publisher.list_topic_subscriptions(
                    request={"topic": topic_name},
                    retry=None,
                    timeout=10,
                )
            )
            active = subscription.state == pubsub_v1.types.Subscription.State.ACTIVE
            pull_only = not (
                subscription.push_config.push_endpoint
                or subscription.bigquery_config.table
                or subscription.cloud_storage_config.bucket
                or subscription.detached
                or subscription.filter
            )
            exclusive = attached == [subscription_name]
            if not (
                topic.name == topic_name
                and subscription.name == subscription_name
                and subscription.topic == topic_name
                and active
                and pull_only
                and exclusive
                and subscription.ack_deadline_seconds == 60
                and subscription.message_retention_duration.total_seconds() == 86400
            ):
                raise ValueError("Unsafe test subscription configuration")
            return PubSubStatus(
                topic=topic_name,
                subscription=subscription_name,
                active=active,
                pull_only=pull_only,
                exclusive_subscription=exclusive,
                ack_deadline_seconds=60,
                retention_seconds=86400,
            )
        finally:
            publisher.transport.close()
            subscriber.close()

    def _gcp_status(self) -> GCPStatus:
        from google.cloud import bigquery

        client = bigquery.Client(project=PROJECT, location=LOCATION)
        try:
            dataset = client.get_dataset(f"{PROJECT}.{DATASET}", retry=None, timeout=10)
            table = client.get_table(f"{PROJECT}.{DATASET}.{TABLE}", retry=None, timeout=10)
            if not (
                client.project == PROJECT
                and dataset.reference.project == PROJECT
                and dataset.dataset_id == DATASET
                and dataset.location == LOCATION
                and table.reference.project == PROJECT
                and table.reference.dataset_id == DATASET
                and table.reference.table_id == TABLE
                and table.table_type == "TABLE"
            ):
                raise ValueError("Unsafe test dataset configuration")
        finally:
            client.close()
        return GCPStatus(
            project=PROJECT,
            dataset=DATASET,
            location=LOCATION,
            table=TABLE,
            verified=True,
            pubsub=self._pubsub_status(),
        )

    async def gcp_status(self) -> GCPStatus:
        return await asyncio.to_thread(self._gcp_status)

    async def pubsub_status(self) -> PubSubStatus:
        return await asyncio.to_thread(self._pubsub_status)
