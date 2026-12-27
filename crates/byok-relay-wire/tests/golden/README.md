# golden

`host-hello-v1.json` 是一条完整的 `host_hello`，由 Node 的 WebCrypto 生成和签名，没有用到这里的 Rust 代码。私钥没有留下。

中继服务端的每一种实现都用这个文件检查自己的验签和 `hostKeyId` 的算法。改了合约就换协议版本，加一个新文件，旧文件不改。
