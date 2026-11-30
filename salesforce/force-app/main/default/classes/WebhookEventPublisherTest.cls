@IsTest
private class WebhookEventPublisherTest {
    private class RelayMockCallout implements HttpCalloutMock {
        public Integer statusCode;
        public String responseBody;
        public HttpRequest capturedRequest;

        public RelayMockCallout(Integer statusCode, String responseBody) {
            this.statusCode = statusCode;
            this.responseBody = responseBody;
        }

        public HttpResponse respond(HttpRequest req) {
            this.capturedRequest = req;
            HttpResponse res = new HttpResponse();
            res.setStatusCode(this.statusCode);
            res.setHeader('Content-Type', 'application/json');
            res.setBody(this.responseBody);
            return res;
        }
    }

    @IsTest
    static void testDeterministicIdempotencyAndHmacSigning() {
        String key1 = WebhookEventPublisher.buildIdempotencyKey(
            'OpportunityClosedWon__e',
            '006xx000004Op200',
            'replay-9001'
        );
        String key2 = WebhookEventPublisher.buildIdempotencyKey(
            'OpportunityClosedWon__e',
            '006xx000004Op200',
            'replay-9001'
        );
        String keyDifferent = WebhookEventPublisher.buildIdempotencyKey(
            'OpportunityClosedWon__e',
            '006xx000004Op200',
            'replay-9002'
        );

        System.assertEquals(key1, key2, 'Same inputs must yield identical Idempotency-Key');
        System.assertNotEquals(key1, keyDifferent, 'Different replayId must yield distinct key');
        System.assert(key1.startsWith('sf_'), 'Key should carry sf_ prefix');

        String sig = WebhookEventPublisher.signPayload(
            'test-secret',
            1700000000L,
            '{"hello":"world"}'
        );
        System.assert(sig.startsWith('sha256='), 'Signature must carry sha256= prefix');
        System.assertEquals(7 + 64, sig.length(), 'SHA-256 hex digest must be 64 chars');
    }

    @IsTest
    static void testPublishAcceptedAndSignedHeaders() {
        RelayMockCallout mock = new RelayMockCallout(
            202,
            '{"status":"accepted","eventId":"evt_001"}'
        );
        Test.setMock(HttpCalloutMock.class, mock);

        Test.startTest();
        WebhookEventPublisher.PublishResult result = WebhookEventPublisher.publishEvent(
            'callout:WebhookRelay/api/webhooks/ingest',
            'dev-relay-hmac-secret-change-me',
            'evt_001',
            'OpportunityClosedWon__e',
            '006xx000004Op200',
            'replay-42',
            new Map<String, Object>{ 'amount' => 50000, 'stage' => 'Closed Won' }
        );
        Test.stopTest();

        System.assertEquals(202, result.statusCode);
        System.assertEquals(false, result.deduplicated);
        System.assertNotEquals(null, mock.capturedRequest.getHeader('X-Relay-Timestamp'));
        System.assert(
            mock.capturedRequest.getHeader('X-Relay-Signature').startsWith('sha256=')
        );
        System.assertEquals(
            result.idempotencyKey,
            mock.capturedRequest.getHeader('Idempotency-Key')
        );
    }

    @IsTest
    static void testPublishDeduplicatedReturnsGracefully() {
        RelayMockCallout mock = new RelayMockCallout(
            200,
            '{"status":"deduplicated","eventId":"evt_001"}'
        );
        Test.setMock(HttpCalloutMock.class, mock);

        Test.startTest();
        WebhookEventPublisher.PublishResult result = WebhookEventPublisher.publishEvent(
            'callout:WebhookRelay/api/webhooks/ingest',
            'dev-relay-hmac-secret-change-me',
            'evt_001',
            'OpportunityClosedWon__e',
            '006xx000004Op200',
            'replay-42',
            null
        );
        Test.stopTest();

        System.assertEquals(200, result.statusCode);
        System.assertEquals(true, result.deduplicated);
    }

    @IsTest
    static void testPublishFailureThrowsException() {
        RelayMockCallout mock = new RelayMockCallout(
            401,
            '{"error":"HMAC-SHA256 signature verification failed"}'
        );
        Test.setMock(HttpCalloutMock.class, mock);

        Boolean threw = false;
        Test.startTest();
        try {
            WebhookEventPublisher.publishEvent(
                'callout:WebhookRelay/api/webhooks/ingest',
                'wrong-secret',
                'evt_002',
                'AccountUpdated__e',
                '001xx000003DG100',
                'replay-99',
                new Map<String, Object>{ 'name' => 'Acme Corp' }
            );
        } catch (WebhookEventPublisher.WebhookPublishException ex) {
            threw = true;
        }
        Test.stopTest();

        System.assertEquals(true, threw, 'Expected WebhookPublishException on HTTP 401');
    }
}
