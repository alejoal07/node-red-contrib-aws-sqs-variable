/**
 * AWS SQS Configuration Node
 *
 * Provides configuration for AWS SQS operations in Node-RED.
 * Supports IAM roles and access key authentication with context support.
 */

const { SQSClient } = require("@aws-sdk/client-sqs");

module.exports = function(RED) {
    /**
     * Helper function to get value from different contexts
     * @param {Object} node - Node instance
     * @param {string} value - Value to get
     * @param {string} type - Type of value (str, flow, global, env)
     * @param {Object} msg - Message object
     * @returns {string} Retrieved value
     */
    function getValueFromContext(node, value, type, msg) {
        if (value === null || value === undefined) return null;

        try {
            let result;
            switch (type) {
                case 'flow':
                    const flowContext = node.context().flow;
                    if (!flowContext) {
                        return null;
                    }
                    result = getNestedValue(flowContext, value);
                    break;
                case 'global':
                    const globalContext = node.context().global;
                    if (!globalContext) {
                        return null;
                    }
                    result = getNestedValue(globalContext, value);
                    break;
                case 'env':
                    result = process.env[value];
                    break;
                case 'msg':
                    result = RED.util.getMessageProperty(msg, value);
                    break;
                default:
                    result = value;
            }

            return result !== undefined ? result : null;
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
        } else {
            return context.get(path);
        }
    }

    /**
     * AWS SQS Configuration Node constructor
     *
     * @param {Object} config - Node configuration
     * @param {string} config.name - Node name
     * @param {boolean} config.useIAMRole - Whether to use IAM role
     */
    function AWSSQSConfigNode(config) {
        RED.nodes.createNode(this, config);
        
        this.name = config.name || "AWS SQS Config";
        this.region = config.region || "eu-central-1";
        
        // Store credential types and values
        this.useIAMRole = config.useIAMRole === true || config.useIAMRole === "true" || config.useIAMRole === 1;
        this.deferMissingConfig = config.deferMissingConfig === undefined ? true : (config.deferMissingConfig === true || config.deferMissingConfig === "true");
        this.regionType = config.regionType || 'str';
        this.regionContext = config.regionContext;
        this.accessKeyIdType = config.accessKeyIdType || 'str';
        this.secretAccessKeyType = config.secretAccessKeyType || 'str';
        this.accessKeyId = config.accessKeyId;
        this.accessKeyIdContext = config.accessKeyIdContext;
        this.secretAccessKey = config.secretAccessKey;
        this.secretAccessKeyContext = config.secretAccessKeyContext;

        /**
         * Parse credential values based on type
         * @param {string} value - Value to parse
         * @param {string} type - Type of value
         * @param {Object} msg - Message object
         * @param {Object} executingNode - Node executing the request
         * @returns {string|null} Parsed value
         */
        this.parseCredentialValue = function(value, type, msg, executingNode) {
            if (!value) {
                return null;
            }
            
            try {
                let result;
                switch (type) {
                    case 'str':
                        result = value;
                        break;
                    case 'flow':
                        result = getValueFromContext(executingNode || this, value, 'flow', msg);
                        break;
                    case 'global':
                        result = getValueFromContext(executingNode || this, value, 'global', msg);
                        break;
                    case 'env':
                        result = process.env[value] || null;
                        break;
                    default:
                        result = value;
                }
                
                return result;
            } catch (error) {
                if (executingNode) {
                    executingNode.error(`Error parsing credential value: ${error.message}`);
                }
                return null;
            }
        };

        /**
         * Resolve region based on configuration
         * @param {Object} msg - Message object
         * @param {Object} executingNode - Node executing the request
         * @returns {string} Region string
         */
        this.resolveRegion = function(msg, executingNode) {
            if (this.regionType === 'str') {
                return this.region || process.env.AWS_REGION || "eu-central-1";
            }

            const resolved = this.parseCredentialValue(this.regionContext, this.regionType, msg, executingNode);
            return resolved || process.env.AWS_REGION || "eu-central-1";
        };

        /**
         * Get credentials based on configuration
         * @param {Object} msg - Message object
         * @param {Object} executingNode - Node executing the request
         * @returns {Object} Credentials object
         */
        this.getCredentials = function(msg, executingNode) {
            if (this.useIAMRole) {
                return {
                    useIAMRole: true,
                    region: this.resolveRegion(msg, executingNode)
                };
            }

            try {
                // Handle Access Key ID
                let accessKeyId;
                if (this.accessKeyIdType === 'str') {
                    accessKeyId = this.credentials?.accessKeyId;
                } else {
                    accessKeyId = this.parseCredentialValue(this.accessKeyIdContext, this.accessKeyIdType, msg, executingNode);
                }

                // Handle Secret Access Key
                let secretAccessKey;
                if (this.secretAccessKeyType === 'str') {
                    secretAccessKey = this.credentials?.secretAccessKey;
                } else {
                    secretAccessKey = this.parseCredentialValue(this.secretAccessKeyContext, this.secretAccessKeyType, msg, executingNode);
                }

                if (!accessKeyId || !secretAccessKey) {
                    const missingFields = [];
                    if (!accessKeyId) missingFields.push('Access Key ID');
                    if (!secretAccessKey) missingFields.push('Secret Access Key');
                    if (this.deferMissingConfig) {
                        return null;
                    }
                    throw new Error(`Missing required credentials: ${missingFields.join(', ')}`);
                }

                return {
                    accessKeyId,
                    secretAccessKey,
                    region: this.resolveRegion(msg, executingNode)
                };
            } catch (err) {
                if (this.deferMissingConfig) {
                    return null;
                }
                throw new Error(`Failed to get AWS credentials: ${err.message}`);
            }
        };

        /**
         * Get AWS SQS client
         * @param {Object} msg - Message object
         * @param {Object} executingNode - Node executing the request
         * @returns {SQSClient} AWS SQS client
         */
        this.getClient = (msg, executingNode) => {
            try {
                if (this.useIAMRole) {
                    return new SQSClient({
                        region: this.resolveRegion(msg, executingNode)
                    });
                }

                const credentials = this.getCredentials(msg, executingNode);
                if (!credentials) {
                    return null;
                }

                return new SQSClient({
                    region: credentials.region,
                    credentials: {
                        accessKeyId: credentials.accessKeyId,
                        secretAccessKey: credentials.secretAccessKey
                    }
                });

            } catch (error) {
                if (executingNode) {
                    executingNode.error(`Failed to create SQS client: ${error.message}`);
                }
                throw error;
            }
        };
    }

    // Register node type with credentials
    RED.nodes.registerType("aws-sqs-config", AWSSQSConfigNode, {
        credentials: {
            accessKeyId: { type: "text" },
            secretAccessKey: { type: "password" }
        },
        defaults: {
            name: { value: "" },
            region: {
                value: "eu-central-1",
                required: false,
                validate: function(v) {
                    if (this.regionType === "str") {
                        return (v || "").trim().length > 0;
                    }
                    return true;
                }
            },
            regionType: { value: "str" },
            regionContext: { value: "" },
            useIAMRole: { value: false, required: true },
            deferMissingConfig: { value: true },
            accessKeyId: { value: "" },
            accessKeyIdType: { value: "str" },
            accessKeyIdContext: { value: "" },
            secretAccessKey: { value: "" },
            secretAccessKeyType: { value: "str" },
            secretAccessKeyContext: { value: "" }
        }
    });
};
