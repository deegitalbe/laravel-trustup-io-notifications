<?php

declare(strict_types=1);

namespace Deegitalbe\TrustupIoNotificationsClient\Events;

use Deegitalbe\TrustupIoNotificationsContracts\Inbound\InboundPayload;

readonly class TrustupIoNotificationInboundReceived
{
    public function __construct(public InboundPayload $payload) {}
}
