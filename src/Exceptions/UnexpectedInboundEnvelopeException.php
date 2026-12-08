<?php

declare(strict_types=1);

namespace Deegitalbe\TrustupIoNotificationsClient\Exceptions;

use RuntimeException;

class UnexpectedInboundEnvelopeException extends RuntimeException
{
    public function __construct()
    {
        parent::__construct('Received an envelope that is not a current-version inbound payload on the inbound topic.');
    }
}
