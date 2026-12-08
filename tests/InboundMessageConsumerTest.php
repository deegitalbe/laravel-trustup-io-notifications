<?php

declare(strict_types=1);

use Deegitalbe\TrustupIoNotificationsClient\Events\TrustupIoNotificationInboundReceived;
use Deegitalbe\TrustupIoNotificationsClient\Exceptions\UnexpectedInboundEnvelopeException;
use Deegitalbe\TrustupIoNotificationsClient\Jobs\HandleNotificationInboundJob;
use Deegitalbe\TrustupIoNotificationsClient\Kafka\Handlers\ConsumeInboundHandler;
use Deegitalbe\TrustupIoNotificationsContracts\Enums\EventDirection;
use Deegitalbe\TrustupIoNotificationsContracts\Enums\NotificationChannel;
use Deegitalbe\TrustupIoNotificationsContracts\Enums\Source;
use Deegitalbe\TrustupIoNotificationsContracts\Envelope;
use Deegitalbe\TrustupIoNotificationsContracts\Exceptions\InvalidEnvelopeException;
use Deegitalbe\TrustupIoNotificationsContracts\Inbound\InboundPayload;
use Deegitalbe\TrustupIoNotificationsContracts\Serialization\EnvelopeSerializer;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Exceptions;
use Illuminate\Support\Facades\Queue;
use Junges\Kafka\Facades\Kafka;

function makeInboundPayload(): InboundPayload
{
    return new InboundPayload(
        source: Source::Marketplace,
        channel: NotificationChannel::WhatsApp,
        providerMessageId: 'wamid.IN1',
        from: '32470000000',
        receivedAt: '2026-12-07T09:12:00+00:00',
        profileName: 'Jean Dupont',
        inReplyTo: null,
        raw: ['from' => '32470000000', 'id' => 'wamid.IN1', 'type' => 'text', 'text' => ['body' => 'Bonjour']],
    );
}

/** @return array<string, mixed> */
function makeInboundEnvelopeBody(): array
{
    return app(EnvelopeSerializer::class)->encode(
        new Envelope(Envelope::CURRENT_VERSION, EventDirection::Inbound, makeInboundPayload()),
    );
}

it('dispatches HandleNotificationInboundJob with the decoded InboundPayload and commits when a valid inbound envelope is consumed', function (): void {
    Queue::fake();
    $consumer = makeMessageConsumerSpy();

    app(ConsumeInboundHandler::class)(makeConsumerMessage(makeInboundEnvelopeBody()), $consumer);

    Queue::assertPushed(HandleNotificationInboundJob::class, fn (HandleNotificationInboundJob $job): bool => $job->payload->toArray() === makeInboundPayload()->toArray());
    expect($consumer->commitCount)->toBe(1);
});

it('fires TrustupIoNotificationInboundReceived with the full InboundPayload when HandleNotificationInboundJob runs', function (): void {
    Event::fake();
    $payload = makeInboundPayload();

    (new HandleNotificationInboundJob($payload))->handle();

    Event::assertDispatched(TrustupIoNotificationInboundReceived::class, fn (TrustupIoNotificationInboundReceived $event): bool => $event->payload === $payload);
});

it('reports, commits and dispatches nothing when the inbound envelope body is malformed', function (): void {
    Queue::fake();
    Exceptions::fake();
    $consumer = makeMessageConsumerSpy();

    app(ConsumeInboundHandler::class)(makeConsumerMessage(['malformed' => true]), $consumer);

    Queue::assertNothingPushed();
    Exceptions::assertReported(InvalidEnvelopeException::class);
    expect($consumer->commitCount)->toBe(1);
});

it('reports, commits and dispatches nothing when the inbound envelope version is unknown', function (): void {
    Queue::fake();
    Exceptions::fake();
    $body = makeInboundEnvelopeBody();
    $body['version'] = 999;
    $consumer = makeMessageConsumerSpy();

    app(ConsumeInboundHandler::class)(makeConsumerMessage($body), $consumer);

    Queue::assertNothingPushed();
    Exceptions::assertReported(UnexpectedInboundEnvelopeException::class);
    expect($consumer->commitCount)->toBe(1);
});

it('reports, commits and dispatches nothing when a status envelope reaches the inbound topic', function (): void {
    Queue::fake();
    Exceptions::fake();
    $consumer = makeMessageConsumerSpy();

    app(ConsumeInboundHandler::class)(makeConsumerMessage(makeStatusEnvelopeBody()), $consumer);

    Queue::assertNothingPushed();
    Exceptions::assertReported(UnexpectedInboundEnvelopeException::class);
    expect($consumer->commitCount)->toBe(1);
});

it('runs the trustup-io-notifications:consume-inbound command without error when no messages are available', function (): void {
    Kafka::fake();

    $this->artisan('trustup-io-notifications:consume-inbound')->assertSuccessful();
});
