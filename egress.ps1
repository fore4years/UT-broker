param([string]$name = "E1")
$client = New-Object System.Net.Sockets.TcpClient("127.0.0.1", 9001)
$stream = $client.GetStream()
$buffer = New-Object byte[] 4096
Write-Host "[$name] connected to 9001"
while ($true) {
    try {
        $n = $stream.Read($buffer, 0, $buffer.Length)
        if ($n -eq 0) {
            Write-Host "[$name] closed"
            break
        }
        $text = [System.Text.Encoding]::UTF8.GetString($buffer, 0, $n)
        Write-Host "[$name] recv $n bytes: $text"
    } catch {
        Write-Host "[$name] read error: $_"
        break
    }
}
$client.Close()