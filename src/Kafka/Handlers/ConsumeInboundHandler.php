<?php

declare(strict_types=1);

namespace Deegitalbe\TrustupIoNotificationsClient\Kafka\Handlers;

use Deegitalbe\TrustupIoNotificationsClient\Exceptions\UnexpectedInboundEnvelopeException;
use Deegitalbe\TrustupIoNotificationsClient\Jobs\HandleNotificationInboundJob;
use Deegitalbe\TrustupIoNotificationsContracts\Envelope;
use Deegitalbe\TrustupIoNotificationsContracts\Inbound\InboundPayload;
use Deegitalbe\TrustupIoNotificationsContracts\Serialization\EnvelopeSerializer;
use Junges\Kafka\Contracts\ConsumerMessage;
use Junges\Kafka\Contracts\Handler;
use Junges\Kafka\Contracts\MessageConsumer;
use Throwable;

class ConsumeInboundHandler implements Handler
{
    public function __construct(private readonly EnvelopeSerializer $serializer) {}

    public function __invoke(ConsumerMessage $message, MessageConsumer $consumer): void
    {
        try {
            /** @var array<string, mixed> $body */
            $body = (array) $message->getBody();

            $envelope = $this->serializer->decode($body);
        } catch (Throwable $exception) {
            report($exception);
            $consumer->commit($message);

            return;
        }

        if ($envelope->version !== Envelope::CURRENT_VERSION || ! $envelope->payload instanceof InboundPayload) {
            report(new UnexpectedInboundEnvelopeException);
            $consumer->commit($message);

            return;
        }

        HandleNotificationInboundJob::dispatch($envelope->payload);

        $consumer->commit($message);
    }
}
