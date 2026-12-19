param([string]$msg = "hello broker")
$client = New-Object System.Net.Sockets.TcpClient("127.0.0.1", 9000)
$stream = $client.GetStream()
$bytes = [System.Text.Encoding]::UTF8.GetBytes($msg)
$stream.Write($bytes, 0, $bytes.Length)
$stream.Flush()
Write-Host "[ingress] sent: $msg"
Start-Sleep -Milliseconds 500
$client.Close()