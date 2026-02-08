
import django.db.models

from django.db.models import (
    ForeignKey, DateTimeField, NullBooleanField, ManyToManyField,
    TextField, CharField, PositiveSmallIntegerField, BooleanField, SET_NULL,
    CASCADE, QuerySet, Q, DateField
)


class Chat(django.db.models.Model):
    external_id = CharField()
    last_message_id = CharField()
    last_message_at = DateTimeField()
    total_messages = PositiveSmallIntegerField()

    # This field is updated when a batch of messages succesfuly stored in dynamo.
    last_message_in_dynamo_at = DateTimeField()


class Customer(django.db.models.Model):
    external_id = CharField()
    name = CharField()
    avatar_url = CharField()
