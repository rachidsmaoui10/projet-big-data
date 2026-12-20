package fr.cytech.integration

import java.io.{BufferedInputStream, IOException, InputStream, RandomAccessFile}
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.time.{Duration, YearMonth}
import scala.util.Using
import org.slf4j.LoggerFactory

final case class TaxiMonth(month: YearMonth) {
  def fileName: String =
    s"yellow_tripdata_${month}.parquet"

  def source: URI =
    URI.create(
      s"https://d37ci6vzurychx.cloudfront.net/trip-data/$fileName"
    )

  def objectKey: String =
    s"nyc_raw/$fileName"
}

object TaxiMonth {
  def parse(value: String): TaxiMonth = {
    require(
      value.matches("[0-9]{4}-(0[1-9]|1[0-2])"),
      "Format attendu : YYYY-MM"
    )
    TaxiMonth(YearMonth.parse(value))
  }
}

object ParquetFiles {
  private val magic =
    "PAR1".getBytes(StandardCharsets.US_ASCII)

  def isMagic(bytes: Array[Byte]): Boolean =
    bytes.sameElements(magic)

  def hasMagic(path: Path): Boolean = {
    if (!Files.isRegularFile(path) || Files.size(path) < 12)
      false
    else {
      Using.resource(new RandomAccessFile(path.toFile, "r")) { file =>
        val start = new Array[Byte](4)
        val end = new Array[Byte](4)

        file.readFully(start)
        file.seek(file.length() - 4)
        file.readFully(end)

        isMagic(start) && isMagic(end)
      }
    }
  }

  def saveLocal(
      input: InputStream,
      expectedLength: Long,
      target: Path
  ): Path = {
    val destination = target.toAbsolutePath.normalize()

    require(!Files.exists(destination),
      s"Le fichier existe deja : $destination")

    Files.createDirectories(destination.getParent)

    val temporary = Files.createTempFile(
      destination.getParent, "taxi-", ".part"
    )

    try {
      val copied = Files.copy(
        input, temporary, StandardCopyOption.REPLACE_EXISTING
      )

      if (copied != expectedLength)
        throw new IOException("Taille telechargee incomplete")

      require(hasMagic(temporary),
        "Signature Parquet invalide")

      Files.move(temporary, destination)
    } finally {
      Files.deleteIfExists(temporary)
    }
  }
}

object TlcClient {
  private val http = HttpClient.newBuilder()
    .followRedirects(HttpClient.Redirect.NORMAL)
    .connectTimeout(Duration.ofSeconds(30))
    .build()

  def withSource[A](period: TaxiMonth)(
      operation: (InputStream, Long) => A
  ): A = {
    withUri(period.source, 12L) { (input, length) =>
      input.mark(4)
      val prefix = input.readNBytes(4)
      if (prefix.length != 4)
        throw new IOException("Flux Parquet incomplet")
      require(ParquetFiles.isMagic(prefix), "Signature Parquet invalide")
      input.reset()
      operation(input, length)
    }
  }

  def withUri[A](uri: URI, minimumLength: Long)(
      operation: (InputStream, Long) => A
  ): A = {
    val request = HttpRequest.newBuilder(uri)
      .header("Accept-Encoding", "identity")
      .timeout(Duration.ofMinutes(10))
      .GET()
      .build()

    val response =
      http.send(request, HttpResponse.BodyHandlers.ofInputStream())

    Using.resource(new BufferedInputStream(response.body())) { input =>
      if (response.statusCode() != 200)
        throw new HttpStatusException(response.statusCode(), uri)

      val length = response.headers()
        .firstValueAsLong("Content-Length")
        .orElse(-1L)

      require(length >= minimumLength,
        "Taille du fichier absente ou invalide")

      operation(input, length)
    }
  }
}

object Main {
  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    args.toList match {
      case "download" :: month :: Nil =>
        val period = TaxiMonth.parse(month)
        val rawDirectory =
          Paths.get(sys.env.getOrElse("RAW_DIR", "../data/raw"))

        val target = rawDirectory.resolve(period.fileName)

        if (Files.exists(target)) {
          require(ParquetFiles.hasMagic(target),
            "Le fichier existant est invalide")
          log.info(s"Fichier deja present : $target")
        } else {
          val path = TransferRetry.run() {
            TlcClient.withSource(period) { (input, length) =>
              ParquetFiles.saveLocal(input, length, target)
            }
          }
          log.info(s"Telechargement termine : $path")
          log.info(s"Taille : ${Files.size(path)} octets")
        }

      case "upload" :: month :: Nil =>
        val directory =
          Paths.get(sys.env.getOrElse("RAW_DIR", "../data/raw"))
        RustFsStorage.upload(TaxiMonth.parse(month), directory)

      case "direct" :: month :: Nil =>
        RustFsStorage.direct(TaxiMonth.parse(month))

      case "download-zones" :: Nil =>
        val directory = Paths.get(
          sys.env.getOrElse("REFERENCE_DIR", "../data/external")
        )
        RustFsStorage.downloadZones(directory)

      case "list" :: Nil =>
        RustFsStorage.list()

      case _ =>
        throw new IllegalArgumentException(
          "Usage : download|upload|direct YYYY-MM, ou download-zones, ou list"
        )
    }
  }
}


object RustFsStorage {
  private val log = LoggerFactory.getLogger(getClass)
  import java.io.OutputStream
  import java.security.{DigestInputStream, MessageDigest}
  import java.util.HexFormat
  import scala.jdk.CollectionConverters._

  import software.amazon.awssdk.auth.credentials.{
    AwsBasicCredentials, StaticCredentialsProvider
  }
  import software.amazon.awssdk.core.sync.RequestBody
  import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration
  import software.amazon.awssdk.retries.StandardRetryStrategy
  import software.amazon.awssdk.core.checksums.{
    RequestChecksumCalculation, ResponseChecksumValidation
  }
  import software.amazon.awssdk.regions.Region
  import software.amazon.awssdk.services.s3.S3Client
  import software.amazon.awssdk.services.s3.model._

  private def required(name: String): String =
    sys.env.get(name).filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(s"Variable manquante : $name")
    }

  private def withClient[A](singleAttempt: Boolean = false)(
      operation: (S3Client, String) => A
  ): A = {
    val bucket = required("S3_BUCKET")

    val builder = S3Client.builder()
      .endpointOverride(URI.create(required("S3_ENDPOINT")))
      .region(Region.US_EAST_1)
      .credentialsProvider(
        StaticCredentialsProvider.create(
          AwsBasicCredentials.create(
            required("RUSTFS_ACCESS_KEY"),
            required("RUSTFS_SECRET_KEY")
          )
        )
      )
      .forcePathStyle(true)
      .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
      .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)

    // Le flux HTTP direct n'est pas rejouable : les reprises sont
    // effectuees au niveau de la commande, avec un nouveau flux.
    if (singleAttempt) {
      builder.overrideConfiguration(
        ClientOverrideConfiguration.builder()
          .retryStrategy(StandardRetryStrategy.builder().maxAttempts(1).build())
          .build()
      )
    }

    Using.resource(builder.build()) { s3 =>
      ensureBucket(s3, bucket)
      operation(s3, bucket)
    }
  }

  private def ensureBucket(client: S3Client, bucket: String): Unit = {
    try {
      client.headBucket(
        HeadBucketRequest.builder().bucket(bucket).build()
      )
      ()
    } catch {
      case error: S3Exception if error.statusCode() == 404 =>
        client.createBucket(
          CreateBucketRequest.builder().bucket(bucket).build()
        )
        log.info(s"Bucket cree : $bucket")
    }
  }

  def sha256(input: InputStream): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val buffer = new Array[Byte](65536)

    Iterator.continually(input.read(buffer))
      .takeWhile(_ != -1)
      .foreach(size => digest.update(buffer, 0, size))

    HexFormat.of().formatHex(digest.digest())
  }

  private def existingSize(
      client: S3Client,
      bucket: String,
      key: String
  ): Option[Long] = {
    try {
      Some(
        client.headObject(
          HeadObjectRequest.builder()
            .bucket(bucket).key(key).build()
        ).contentLength().longValue()
      )
    } catch {
      case error: S3Exception if error.statusCode() == 404 => None
    }
  }

  private def request(
      bucket: String,
      period: TaxiMonth
  ): PutObjectRequest =
    PutObjectRequest.builder()
      .bucket(bucket)
      .key(period.objectKey)
      .contentType("application/octet-stream")
      .metadata(
        Map(
          "source-url" -> period.source.toString,
          "source-month" -> period.month.toString
        ).asJava
      )
      .build()

  private def verify(
      client: S3Client,
      bucket: String,
      key: String,
      length: Long,
      expectedHash: String
  ): Unit = {
    require(
      existingSize(client, bucket, key).contains(length),
      "Taille S3 incorrecte"
    )

    val remoteHash = Using.resource(
      client.getObject(
        GetObjectRequest.builder()
          .bucket(bucket).key(key).build()
      )
    )(input => sha256(input))

    require(remoteHash == expectedHash, "SHA-256 S3 incorrect")

    log.info(s"Objet verifie : s3://$bucket/$key")
    log.info(s"Taille : $length octets")
    log.info(s"SHA-256 : $remoteHash")
  }

  def upload(period: TaxiMonth, directory: Path): Unit = {
    val file = directory.resolve(period.fileName)

    require(ParquetFiles.hasMagic(file),
      s"Fichier absent ou invalide : $file")

    val length = Files.size(file)
    val hash = Using.resource(Files.newInputStream(file))(sha256)

    withClient() { (client, bucket) =>
      existingSize(client, bucket, period.objectKey) match {
        case Some(size) =>
          require(size == length, "Objet existant de taille differente")
          log.info("Objet deja present, aucun ecrasement")

        case None =>
          client.putObject(
            request(bucket, period),
            RequestBody.fromFile(file)
          )
      }

      verify(client, bucket, period.objectKey, length, hash)
    }
  }

  def direct(period: TaxiMonth): Unit = TransferRetry.run() {
    withClient(singleAttempt = true) { (client, bucket) =>
      TlcClient.withSource(period) { (input, length) =>
        val digest = MessageDigest.getInstance("SHA-256")
        val stream = new DigestInputStream(input, digest)

        existingSize(client, bucket, period.objectKey) match {
          case Some(size) =>
            require(size == length, "Objet existant de taille differente")
            if (stream.transferTo(OutputStream.nullOutputStream()) != length)
              throw new IOException("Flux source incomplet")
            log.info("Objet deja present, aucun ecrasement")

          case None =>
            client.putObject(
              request(bucket, period),
              RequestBody.fromInputStream(stream, length)
            )
        }

        val hash = HexFormat.of().formatHex(digest.digest())
        verify(client, bucket, period.objectKey, length, hash)
      }
    }
  }

  def downloadZones(directory: Path): Unit = TransferRetry.run() {
    val file = directory.resolve(ZoneReference.fileName)
    val path = if (Files.exists(file)) {
      ZoneReference.validate(file)
      file
    } else {
      TlcClient.withUri(ZoneReference.source, 1L) { (input, length) =>
        ZoneReference.saveLocal(input, length, file)
      }
    }

    val length = Files.size(path)
    val hash = Using.resource(Files.newInputStream(path))(sha256)

    withClient(singleAttempt = true) { (client, bucket) =>
      existingSize(client, bucket, ZoneReference.objectKey) match {
        case Some(size) =>
          require(size == length, "Referentiel distant de taille differente")
          log.info("Referentiel deja present, aucun ecrasement")
        case None =>
          val req = PutObjectRequest.builder()
            .bucket(bucket).key(ZoneReference.objectKey)
            .contentType("text/csv")
            .metadata(Map("source-url" -> ZoneReference.source.toString).asJava)
            .build()
          client.putObject(req, RequestBody.fromFile(path))
      }
      verify(client, bucket, ZoneReference.objectKey, length, hash)
      log.info(s"Referentiel local valide : ${path.toAbsolutePath}")
    }
  }

  def list(): Unit = {
    withClient() { (client, bucket) =>
      val query = ListObjectsV2Request.builder()
        .bucket(bucket)
        .prefix("nyc_raw/")
        .build()

      client.listObjectsV2Paginator(query).asScala.foreach { page =>
        page.contents().asScala.foreach { item =>
          Console.out.printf("%s - %d octets%n", item.key(), item.size())
        }
      }
    }
  }
}
