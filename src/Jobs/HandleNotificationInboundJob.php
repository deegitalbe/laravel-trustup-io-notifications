<?php

declare(strict_types=1);

namespace Deegitalbe\TrustupIoNotificationsClient\Jobs;

use Deegitalbe\TrustupIoNotificationsClient\Events\TrustupIoNotificationInboundReceived;
use Deegitalbe\TrustupIoNotificationsContracts\Inbound\InboundPayload;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\SerializesModels;

class HandleNotificationInboundJob implements ShouldQueue
{
    use Dispatchable;
    use InteractsWithQueue;
    use Queueable;
    use SerializesModels;

    public function __construct(public readonly InboundPayload $payload) {}

    public function handle(): void
    {
        event(new TrustupIoNotificationInboundReceived($this->payload));
    }
}
