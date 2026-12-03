<?php
// Place at the webhook endpoint. Configure both environment values for this receiver.
// Preserve the original Host and request URI when proxying to this application.
$secret = getenv('RELAY_SECRET');
$expectedSource = getenv('HOOKS_EXPECTED_SOURCE');
$body = file_get_contents('php://input');
if (!$secret || !$expectedSource || $body === false) {
    http_response_code(500);
    exit;
}
$header = static fn(string $name): string => $_SERVER['HTTP_X_RELAY_' . $name] ?? '';
$fields = [
    'hooks-v2', $header('MODE'), $header('SOURCE'), $header('EVENT_ID'),
    $_SERVER['REQUEST_METHOD'], strtolower($_SERVER['HTTP_HOST'] ?? ''),
    $_SERVER['REQUEST_URI'], $header('RECEIVED_AT'), $header('ATTEMPT'),
    $header('EVENT_TYPE'), $header('CLIENT_IP'), hash('sha256', $body),
];
$message = '';
foreach ($fields as $field) {
    $message .= pack('N', strlen($field)) . $field;
}
if ($header('MODE') !== 'delivery' || $header('SOURCE') !== $expectedSource ||
    $header('EVENT_ID') === '' ||
    !hash_equals(hash_hmac('sha256', $message, $secret), $header('SIGNATURE_V2'))) {
    http_response_code(401);
    exit;
}
// Validate the event and commit the business change and its idempotency record
// together here. Respond with success only after that transaction commits.
// Keep this example closed until you have implemented the handler.
http_response_code(501);
