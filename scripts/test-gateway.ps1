param(
    [string]$Uri = "ws://localhost:8080/ws/audio",
    [int]$Chunks = 5,
    [int]$ChunkBytes = 3200,
    [int]$DelayMs = 100
)

$client = [System.Net.WebSockets.ClientWebSocket]::new()
$cancel = [System.Threading.CancellationToken]::None

function Receive-Text {
    param([System.Net.WebSockets.ClientWebSocket]$Client)

    $buffer = [byte[]]::new(8192)
    $segment = [System.ArraySegment[byte]]::new($buffer)
    $result = $Client.ReceiveAsync($segment, $cancel).GetAwaiter().GetResult()

    if ($result.MessageType -eq [System.Net.WebSockets.WebSocketMessageType]::Close) {
        return "<closed>"
    }

    return [System.Text.Encoding]::UTF8.GetString($buffer, 0, $result.Count)
}

try {
    Write-Host "Connecting to $Uri"
    $client.ConnectAsync([Uri]$Uri, $cancel).GetAwaiter().GetResult()

    Write-Host "SERVER:" (Receive-Text $client)

    $pingBytes = [System.Text.Encoding]::UTF8.GetBytes("ping")
    $client.SendAsync(
        [System.ArraySegment[byte]]::new($pingBytes),
        [System.Net.WebSockets.WebSocketMessageType]::Text,
        $true,
        $cancel
    ).GetAwaiter().GetResult()

    Write-Host "SERVER:" (Receive-Text $client)

    for ($i = 1; $i -le $Chunks; $i++) {
        $audioBytes = [byte[]]::new($ChunkBytes)
        [System.Random]::new().NextBytes($audioBytes)

        $client.SendAsync(
            [System.ArraySegment[byte]]::new($audioBytes),
            [System.Net.WebSockets.WebSocketMessageType]::Binary,
            $true,
            $cancel
        ).GetAwaiter().GetResult()

        Write-Host "Sent binary chunk $i ($ChunkBytes bytes)"
        Write-Host "SERVER:" (Receive-Text $client)
        Start-Sleep -Milliseconds $DelayMs
    }
}
finally {
    if ($client.State -eq [System.Net.WebSockets.WebSocketState]::Open) {
        $client.CloseAsync(
            [System.Net.WebSockets.WebSocketCloseStatus]::NormalClosure,
            "test complete",
            $cancel
        ).GetAwaiter().GetResult()
    }

    $client.Dispose()
}
