#!/bin/bash

# This script generates all the necessary TLS certificates for setting up
# a secure Kafka cluster with mTLS authentication using a more robust openssl-centric approach.

# Stop on any error
set -e

# --- Configuration ---
PASSWORD="password" # Use a secure password in production
COUNTRY="US"
STATE="California"
LOCALITY="San Francisco"
ORGANIZATION="Jules Corp"
CN_BROKER="kafka-broker"
CN_CLIENT="kafka-client"
CERT_VALIDITY=365 # Days

# --- Script ---

# 1. Clean up and create a directory for certs
echo "Cleaning up and creating certs directory..."
rm -rf certs
mkdir -p certs
cd certs

# 2. Generate Certificate Authority (CA)
echo "Generating CA..."
openssl genrsa -aes256 -passout pass:$PASSWORD -out ca.key 4096
openssl req -new -x509 -passin pass:$PASSWORD -key ca.key -out ca.crt -days $CERT_VALIDITY \
  -subj "/C=$COUNTRY/ST=$STATE/L=$LOCALITY/O=$ORGANIZATION/OU=CA/CN=JulesCA"

# 3. Generate Broker Certificate
echo "Generating Broker Certificate..."
# Generate broker's private key
openssl genrsa -out broker.key 4096
# Create a Certificate Signing Request (CSR) for the broker
openssl req -new -key broker.key -out broker.csr \
  -subj "/C=$COUNTRY/ST=$STATE/L=$LOCALITY/O=$ORGANIZATION/OU=Broker/CN=$CN_BROKER"
# Sign the broker's CSR with the CA
openssl x509 -req -in broker.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out broker.crt \
  -days $CERT_VALIDITY -passin pass:$PASSWORD

# 4. Generate Client Certificate
echo "Generating Client Certificate..."
# Generate client's private key
openssl genrsa -out client.key 4096
# Create a CSR for the client
openssl req -new -key client.key -out client.csr \
  -subj "/C=$COUNTRY/ST=$STATE/L=$LOCALITY/O=$ORGANIZATION/OU=Client/CN=$CN_CLIENT"
# Sign the client's CSR with the CA
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out client.crt \
  -days $CERT_VALIDITY -passin pass:$PASSWORD

# 5. Create Keystores and Truststores for Kafka (in PKCS12 format)
echo "Creating Keystores and Truststores..."

# Create the main truststore for brokers and clients to trust the CA
keytool -import -keystore kafka.truststore.p12 -alias CARoot -file ca.crt \
  -storepass $PASSWORD -noprompt -storetype PKCS12

# Create the broker's keystore and import its signed certificate and the CA cert
openssl pkcs12 -export -in broker.crt -inkey broker.key -certfile ca.crt \
  -name $CN_BROKER -out kafka.keystore.p12 -passout pass:$PASSWORD

# Create the client's keystore for Java/JVM clients (not used by Go, but good practice)
openssl pkcs12 -export -in client.crt -inkey client.key -certfile ca.crt \
  -name $CN_CLIENT -out kafka.client.keystore.p12 -passout pass:$PASSWORD

# 6. Organize PEM files for the Go client
echo "Organizing PEM files for Go client..."
mkdir -p go-client-certs
cp ca.crt ./go-client-certs/
cp client.crt ./go-client-certs/
# Decrypt the client key for easier use in Go (in a real scenario, you might load the encrypted key)
openssl rsa -in client.key -out ./go-client-certs/client.key

echo "Certificates generated successfully in the 'certs' directory."
cd ..
