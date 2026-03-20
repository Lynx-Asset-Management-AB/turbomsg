/** Configures the native Bun.S3Client (IRSA/IAM aware) */

const client = new Bun.S3Client({
  endpoint: process.env.S3_ENDPOINT,
  bucket: process.env.S3_BUCKET,
  region: process.env.S3_REGION ?? "us-east-1",
  accessKeyId: process.env.S3_ACCESS_KEY_ID ?? process.env.AWS_ACCESS_KEY_ID,
  secretAccessKey: process.env.S3_SECRET_ACCESS_KEY ?? process.env.AWS_SECRET_ACCESS_KEY,
  sessionToken: process.env.S3_SESSION_TOKEN ?? process.env.AWS_SESSION_TOKEN,
});

export default client;
