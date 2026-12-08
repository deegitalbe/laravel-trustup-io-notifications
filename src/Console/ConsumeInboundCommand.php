<?php

declare(strict_types=1);

namespace Deegitalbe\TrustupIoNotificationsClient\Console;

use Deegitalbe\TrustupIoNotificationsClient\Kafka\Handlers\ConsumeInboundHandler;
use Deegitalbe\TrustupIoNotificationsContracts\Kafka\KafkaFactory;
use Illuminate\Console\Command;
use RuntimeException;

class ConsumeInboundCommand extends Command
{
    protected $signature = 'trustup-io-notifications:consume-inbound';

    protected $description = 'Consume inbound messages relayed by the notification service from Kafka.';

    public function __construct(
        private readonly ConsumeInboundHandler $handler,
        private readonly KafkaFactory $kafkaFactory,
    ) {
        parent::__construct();
    }

    public function handle(): void
    {
        $consumer = $this->kafkaFactory->consumer([config('trustup-io-notifications-contracts.topics.inbound')])
            ->withManualCommit()
            ->withDlq(config('trustup-io-notifications-contracts.topics.dlq'))
            ->withHandler($this->handler)
            ->onStopConsuming(function (): void {
                report(new RuntimeException('trustup-io-notifications:consume-inbound stopped consuming.'));
            })
            ->build();

        $consumer->consume();
    }
}
