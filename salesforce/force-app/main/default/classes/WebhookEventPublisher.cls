/**
 * @description Publishes Salesforce Platform Events / CDC notifications to the
 * Resilient Webhook & Event Sync Relay with HMAC-SHA256 request signing and
 * deterministic Idempotency-Key generation.
 */
public with sharing class WebhookEventPublisher {
    public class WebhookPublishException extends Exception {}

    public class PublishResult {
        public Integer statusCode;
        public String body;
        public String idempotencyKey;
        public Boolean deduplicated;

        public PublishResult(
            Integer statusCode,
            String body,
            String idempotencyKey,
            Boolean deduplicated
        ) {
            this.statusCode = statusCode;
            this.body = body;
            this.idempotencyKey = idempotencyKey;
            this.deduplicated = deduplicated;
        }
    }

    /**
     * @description Builds a deterministic Idempotency-Key so Salesforce trigger
     * retries or Platform Event ReplayId redeliveries never create duplicate downstream writes.
     */
    public static String buildIdempotencyKey(
        String eventType,
        String recordId,
        String replayOrCorrelationId
    ) {
        String canonical =
            String.escapeSingleQuotes(eventType) +
            ':' +
            String.escapeSingleQuotes(recordId) +
            ':' +
            String.escapeSingleQuotes(replayOrCorrelationId);
        Blob digest = Crypto.generateDigest('SHA-256', Blob.valueOf(canonical));
        return 'sf_' + EncodingUtil.convertToHex(digest).toLowerCase().substring(0, 32);
    }

    /**
     * @description Computes HMAC-SHA256 over `${timestampSec}.${rawBody}` matching
     * the relay server's verification contract (`X-Relay-Signature`).
     */
    public static String signPayload(
        String sharedSecret,
        Long timestampSec,
        String rawBody
    ) {
        if (String.isBlank(sharedSecret)) {
            throw new WebhookPublishException('Shared webhook secret must not be blank.');
        }
        String signedInput = String.valueOf(timestampSec) + '.' + rawBody;
        Blob mac = Crypto.generateMac(
            'HmacSHA256',
            Blob.valueOf(signedInput),
            Blob.valueOf(sharedSecret)
        );
        return 'sha256=' + EncodingUtil.convertToHex(mac).toLowerCase();
    }

    /**
     * @description Signs and sends a single CRM event to POST /api/webhooks/ingest.
     */
    public static PublishResult publishEvent(
        String relayEndpointUrl,
        String sharedSecret,
        String eventId,
        String eventType,
        String recordId,
        String replayId,
        Map<String, Object> domainPayload
    ) {
        String idempotencyKey = buildIdempotencyKey(eventType, recordId, replayId);
        Long timestampSec = DateTime.now().getTime() / 1000;

        Map<String, Object> envelope = new Map<String, Object>{
            'eventId' => eventId,
            'source' => 'salesforce.platform_event',
            'eventType' => eventType,
            'idempotencyKey' => idempotencyKey,
            'occurredAt' => DateTime.now().formatGmt('yyyy-MM-dd\'T\'HH:mm:ss.SSS\'Z\''),
            'payload' => domainPayload == null ? new Map<String, Object>() : domainPayload
        };

        String rawBody = JSON.serialize(envelope);
        String signature = signPayload(sharedSecret, timestampSec, rawBody);

        HttpRequest req = new HttpRequest();
        req.setEndpoint(relayEndpointUrl);
        req.setMethod('POST');
        req.setTimeout(10000);
        req.setHeader('Content-Type', 'application/json');
        req.setHeader('X-Relay-Timestamp', String.valueOf(timestampSec));
        req.setHeader('X-Relay-Signature', signature);
        req.setHeader('Idempotency-Key', idempotencyKey);
        req.setBody(rawBody);

        Http http = new Http();
        HttpResponse res = http.send(req);
        Integer code = res.getStatusCode();

        if (code == 202) {
            return new PublishResult(code, res.getBody(), idempotencyKey, false);
        }
        if (code == 200) {
            return new PublishResult(code, res.getBody(), idempotencyKey, true);
        }

        throw new WebhookPublishException(
            'Relay rejected webhook with HTTP ' + code + ': ' + res.getBody()
        );
    }
}
