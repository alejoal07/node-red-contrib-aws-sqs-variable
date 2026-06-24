/**
 * AWS SQS Node for Node-RED
 *
 * Supports sending and receiving messages from SQS with flexible inputs.
 */

const {
    SQSClient,
    SendMessageCommand,
    ReceiveMessageCommand,
    DeleteMessageCommand
} = require("@aws-sdk/client-sqs");

module.exports = function(RED) {
    /**
     * Get value from different input types
     * @param {string} value - Value to get
     * @param {string} type - Type of value (str, msg, flow, global, env)
     * @param {Object} msg - Message object
     * @param {Object} node - Node instance
     * @returns {string|null} Retrieved value
     */
    function getValue(value, type, msg, node) {
        if (value === null || value === undefined) return null;

        try {
            let result;
            switch (type) {
                case 'msg':
                    result = RED.util.getMessageProperty(msg, value);
                    break;
                case 'flow':
                    result = getNestedValue(node.context().flow, value);
                    break;
                case 'global':
                    result = getNestedValue(node.context().global, value);
                    break;
                case 'env':
                    result = process.env[value];
                    break;
                default:
                    result = value;
            }
            return result;
        } catch (err) {
            throw new Error(`Failed to get value for type: ${type}, value: ${value}. Error: ${err.message}`);
        }
    }

    /**
     * Helper function to get nested values like "all_vars.host"
     * @param {Object} context - Context object
     * @param {string} path - Dot-separated path
     * @returns {*} Retrieved value
     */
    function getNestedValue(context, path) {
        if (!context) return undefined;
        if (path.includes('.')) {
            const parts = path.split('.');
            let result = context.get(parts[0]);
            for (let i = 1; i < parts.length; i++) {
                if (result && typeof result === 'object') {
                    result = result[parts[i]];
                } else {
                    return undefined;
                }
            }
            return result;
        }
        return context.get(path);
    }

    function AWSSQSNode(config) {
        RED.nodes.createNode(this, config);
        const node = this;
        const sqsConfig = RED.nodes.getNode(config.awsConfig);

        if (!sqsConfig) {
            node.error("AWS SQS configuration not found.");
            return;
        }

        // Store configuration
        node.operation = config.operation;
        node.queueUrl = config.queueUrl;
        node.queueUrlType = config.queueUrlType;
        node.messageBody = config.messageBody;
        node.messageBodyType = config.messageBodyType;
        node.messageGroupId = config.messageGroupId;
        node.messageGroupIdType = config.messageGroupIdType;
        node.messageDeduplicationId = config.messageDeduplicationId;
        node.messageDeduplicationIdType = config.messageDeduplicationIdType;
        node.maxNumberOfMessages = parseInt(config.maxNumberOfMessages, 10) || 1;
        node.waitTimeSeconds = parseInt(config.waitTimeSeconds, 10) || 0;
        node.visibilityTimeout = parseInt(config.visibilityTimeout, 10) || 30;
        node.deleteAfterReceive = config.deleteAfterReceive === true || config.deleteAfterReceive === "true";
        node.parseJsonBody = config.parseJsonBody === true || config.parseJsonBody === "true";
        node.pollEnabled = config.pollEnabled === true || config.pollEnabled === "true";
        node.pollIntervalSeconds = parseInt(config.pollIntervalSeconds, 10) || 30;

        let pollTimer = null;
        let isPolling = false;

        function setPollingStatus() {
            if (node.operation === "receive" && node.pollEnabled) {
                const interval = Math.max(node.pollIntervalSeconds, 1);
                node.status({ fill: "yellow", shape: "dot", text: `Waiting (${interval}s)` });
            }
        }

        async function handleMessage(msg, send, done, fromPolling) {
            try {
                const client = sqsConfig.getClient(msg, node);
                
                if (!client || !(client instanceof SQSClient)) {
                    if (sqsConfig.deferMissingConfig) {
                        node.status({ fill: "yellow", shape: "ring", text: "Waiting for configuration" });
                        return;
                    }
                    throw new Error("Failed to initialize SQS client");
                }

                const queueUrl = getValue(node.queueUrl, node.queueUrlType, msg, node) || msg.queueUrl;
                if (!queueUrl) {
                    throw new Error("Queue URL is required. Provide it in node configuration or msg.queueUrl");
                }

                if (node.operation === "send") {
                    let bodyValue = getValue(node.messageBody, node.messageBodyType, msg, node);
                    if (bodyValue === null || bodyValue === undefined) {
                        bodyValue = msg.payload;
                    }

                    if (bodyValue === null || bodyValue === undefined) {
                        throw new Error("Message body is required");
                    }

                    const bodyString = typeof bodyValue === "string" ? bodyValue : JSON.stringify(bodyValue);

                    node.status({ fill: "blue", shape: "dot", text: "Sending message..." });

                    const messageGroupId = getValue(node.messageGroupId, node.messageGroupIdType, msg, node) || msg.messageGroupId;
                    const messageDeduplicationId = getValue(node.messageDeduplicationId, node.messageDeduplicationIdType, msg, node) || msg.messageDeduplicationId;

                    const sendParams = {
                        QueueUrl: queueUrl,
                        MessageBody: bodyString
                    };

                    if (messageGroupId) {
                        sendParams.MessageGroupId = messageGroupId;
                    }
                    if (messageDeduplicationId) {
                        sendParams.MessageDeduplicationId = messageDeduplicationId;
                    }

                    const response = await client.send(new SendMessageCommand(sendParams));

                    msg.payload = {
                        messageId: response.MessageId,
                        md5OfMessageBody: response.MD5OfMessageBody
                    };

                    node.status({ fill: "green", shape: "dot", text: "Message sent" });
                    send(msg);
                    done();
                    return;
                }

                // Delete message
                if (node.operation === "delete") {

                    const receiptHandle = msg.payload?.ReceiptHandle;

                    if (!receiptHandle) {
                        throw new Error(
                            "Delete operation requires msg.payload.ReceiptHandle"
                        );
                    }

                    node.status({
                        fill: "blue",
                        shape: "dot",
                        text: "Deleting message..."
                    });

                    await client.send(
                        new DeleteMessageCommand({

                            QueueUrl: queueUrl,

                            ReceiptHandle: receiptHandle

                        })
                    );

                    node.status({
                        fill: "green",
                        shape: "dot",
                        text: "Message deleted"
                    });

                    send(msg);
                    done();
                    return;
                }

                // Receive messages
                if (fromPolling) {
                    node.status({ fill: "blue", shape: "dot", text: "Polling..." });
                } else {
                    node.status({ fill: "blue", shape: "dot", text: "Receiving messages..." });
                }

                const receiveParams = {
                    QueueUrl: queueUrl,
                    MaxNumberOfMessages: Math.min(Math.max(node.maxNumberOfMessages, 1), 10),
                    WaitTimeSeconds: Math.min(Math.max(node.waitTimeSeconds, 0), 20),
                    VisibilityTimeout: Math.min(Math.max(node.visibilityTimeout, 0), 43200)
                };

                const response = await client.send(new ReceiveMessageCommand(receiveParams));
                const messages = response.Messages || [];

                if (node.parseJsonBody && messages.length > 0) {
                    for (const message of messages) {
                        if (typeof message.Body === "string") {
                            try {
                                message.Body = JSON.parse(message.Body);
                            } catch (parseError) {
                                // Keep string body if parsing fails
                            }
                        }
                    }
                }

                if (node.deleteAfterReceive && messages.length > 0) {
                    for (const message of messages) {
                        if (message.ReceiptHandle) {
                            await client.send(new DeleteMessageCommand({
                                QueueUrl: queueUrl,
                                ReceiptHandle: message.ReceiptHandle
                            }));
                        }
                    }
                }

                msg.payload = messages;
                node.status({ fill: "green", shape: "dot", text: "Messages received" });
                if (fromPolling) {
                    setPollingStatus();
                }
                send(msg);
                done();

            } catch (err) {
                node.error(err.message, msg);
                node.status({ fill: "red", shape: "ring", text: err.message });
                
                msg.payload = { error: err.message };
                send(msg);
                done();
                if (fromPolling) {
                    setPollingStatus();
                }
            }
        }

        node.on('input', async (msg, send, done) => {
            await handleMessage(msg, send, done, false);
        });

        node.status({});

        if (node.operation === "receive" && node.pollEnabled) {
            const intervalMs = Math.max(node.pollIntervalSeconds, 1) * 1000;
            setPollingStatus();
            pollTimer = setInterval(async () => {
                if (isPolling) return;
                isPolling = true;
                try {
                    await handleMessage({}, node.send.bind(node), () => {}, true);
                } finally {
                    isPolling = false;
                }
            }, intervalMs);
        }

        node.on('close', () => {
            if (pollTimer) {
                clearInterval(pollTimer);
                pollTimer = null;
            }
        });
    }

    RED.nodes.registerType("aws-sqs", AWSSQSNode);
};
