# @deegitalbe/laravel-trustup-io-notifications

## 1.1.1

### Patch Changes

- Updated dependencies [7978515]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.23.0

## 1.1.0

### Minor Changes

- 64b376e: Pros receive marketplace notifications on WhatsApp and their answers reach the marketplace
  
  - Send template, text, buttons, list, link button and reaction messages through the Meta Cloud API, and report each one as sent with WhatsApp's message reference or as failed with WhatsApp's error code and explanation.
  - Retry timeouts, 429s, 5xx and WhatsApp's overloaded codes up to 5 times before reporting a send as failed.
  - Answer Meta's address verification on GET /api/webhooks/whatsapp/{source} and refuse notifications without a valid signature with a 401.
  - Turn WhatsApp delivered, read and failed news into Delivered, Opened and Undeliverable events on the original message.
  - Publish every message a pro writes back on the new notifications.inbound topic, with the original notification attached when it answers a known send, and let an app that owns a WhatsApp number react to it through the trustup-io-notifications:consume-inbound command and the TrustupIoNotificationInboundReceived event.
  <!-- release-note: impact=product-visible linear=TDD-8318 -->

### Patch Changes

- Updated dependencies [64b376e]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.22.0

## 1.0.26

### Patch Changes

- Updated dependencies [ba0dd46]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.21.0

## 1.0.25

### Patch Changes

- Updated dependencies [b374bde]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.20.0

## 1.0.24

### Patch Changes

- Updated dependencies [2a4f47a]
- Updated dependencies [d80602f]
- Updated dependencies [178aec8]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.19.0

## 1.0.23

### Patch Changes

- Updated dependencies [03dfad7]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.18.0

## 1.0.22

### Patch Changes

- Updated dependencies [ecdeb05]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.17.0

## 1.0.21

### Patch Changes

- Updated dependencies [0fd230b]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.16.0

## 1.0.20

### Patch Changes

- Updated dependencies [8202a6d]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.15.0

## 1.0.19

### Patch Changes

- Updated dependencies [fc11506]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.14.0

## 1.0.18

### Patch Changes

- Updated dependencies [8b14f31]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.13.0

## 1.0.17

### Patch Changes

- 9b014a8: Follow the contracts event correlation fields

  The client carries no code change: the status and engagement events it dispatches now expose the new nullable fields from the contracts package.

- Updated dependencies [9b014a8]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.12.0

## 1.0.16

### Patch Changes

- Updated dependencies [f7bdc11]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.11.1

## 1.0.15

### Patch Changes

- fbce72e: Follow the contracts V3 email fields and notification types

  The client carries no code change: it picks up the new `NotificationType` cases and the nullable `*NotificationData` fields from the contracts package.

- Updated dependencies [fbce72e]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.11.0

## 1.0.14

### Patch Changes

- Updated dependencies [c24d0f2]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.10.0

## 1.0.13

### Patch Changes

- Updated dependencies [45ffba8]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.9.2

## 1.0.12

### Patch Changes

- Updated dependencies [bde4224]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.9.1

## 1.0.11

### Patch Changes

- Updated dependencies [4f45716]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.9.0

## 1.0.10

### Patch Changes

- Updated dependencies [e5c4656]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.8.0

## 1.0.9

### Patch Changes

- Updated dependencies [91ed9c1]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.7.0

## 1.0.8

### Patch Changes

- Updated dependencies [b682c06]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.6.0

## 1.0.7

### Patch Changes

- Updated dependencies [b23de44]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.5.0

## 1.0.6

### Patch Changes

- Updated dependencies [cc6ad4c]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.4.0

## 1.0.5

### Patch Changes

- Updated dependencies [0a8f555]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.3.1

## 1.0.4

### Patch Changes

- Updated dependencies [2a16b5b]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.3.0

## 1.0.3

### Patch Changes

- f4562d2: Publish and consume through the contracts KafkaFactory

  - Replace the bare `Kafka::` producer and consumer calls with the injected contracts `KafkaFactory`, so publishing a request and consuming statuses/engagements authenticate against SASL brokers (Azure Event Hubs).
  - Read the Kafka connection and topics from the contracts-owned config; the client keeps its own `trustup-io-notifications` config for the `source` it stamps on outgoing events (the producer's identity, read only by the client).

- Updated dependencies [f4562d2]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.2.0

## 1.0.2

### Patch Changes

- Updated dependencies [c7e1031]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.1.0

## 1.0.1

### Patch Changes

- Updated dependencies [d74da23]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@3.0.0

## 1.0.0

### Major Changes

- 970a5b8: Pass the notifiable to both `SendsTrustupIoNotification` methods, so a host notification can derive its payload and its channel restriction from the recipient instead of constructor state alone.

  - `toTrustupIoNotificationsData()` now takes a required `object $notifiable`.
  - `restrictTrustupIoNotificationsChannels()` now takes a required `object $notifiable`.
  - `TrustupIoNotificationsChannel::send()` forwards the notifiable it received to both calls, on the model path and on the `AnonymousNotifiable` path alike.
  - `InteractsWithTrustupIoNotifications` mirrors the parameter on its default restriction, which still returns `null`.
  - Breaking: every host notification implementing the contract must add the parameter to both methods. The parameter is typed `object` because the channel also accepts Laravel's `AnonymousNotifiable`.

## 0.5.12

### Patch Changes

- Updated dependencies [1f193ba]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@2.0.0

## 0.5.11

### Patch Changes

- Updated dependencies [493c1b4]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@1.0.0

## 0.5.10

### Patch Changes

- Updated dependencies [0d91807]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.14.0

## 0.5.9

### Patch Changes

- Updated dependencies [9b248a6]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.13.0

## 0.5.8

### Patch Changes

- Updated dependencies [c875cbf]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.12.0

## 0.5.7

### Patch Changes

- Updated dependencies [75f994e]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.11.0

## 0.5.6

### Patch Changes

- Updated dependencies [4a542d7]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.10.0

## 0.5.5

### Patch Changes

- Updated dependencies [f6d5549]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.9.0

## 0.5.4

### Patch Changes

- Updated dependencies [82b862b]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.8.0

## 0.5.3

### Patch Changes

- Updated dependencies [90e41e4]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.7.0

## 0.5.2

### Patch Changes

- Updated dependencies [20f2ed5]
- Updated dependencies [20f2ed5]
- Updated dependencies [20f2ed5]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.6.0

## 0.5.1

### Patch Changes

- 59709ec: Align internal dependency constraint with monorepo-builder in CI
- Updated dependencies [59709ec]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.5.1

## 0.5.0

### Minor Changes

- fd5ac83: Publish packages with the aligned dependency constraint

### Patch Changes

- Updated dependencies [fd5ac83]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.5.0

## 0.4.0

### Minor Changes

- eaedf36: Publish packages to their Packagist mirrors

### Patch Changes

- Updated dependencies [eaedf36]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.4.0

## 0.3.0

### Minor Changes

- b9787a5: Publish the Laravel client package to Packagist

### Patch Changes

- Updated dependencies [b9787a5]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.3.0

## 0.2.0

### Minor Changes

- f27d163: First public release of the Laravel client package

  - Send notifications from a source application via `notify()`, with per-source routing and recipient resolution.
  - Consume delivery status and engagement feedback over Kafka.
  - Installable via `composer require deegitalbe/laravel-trustup-io-notifications`.

### Patch Changes

- Updated dependencies [f27d163]
  - @deegitalbe/laravel-trustup-io-notifications-contracts@0.2.0
