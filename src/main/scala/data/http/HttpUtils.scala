package data.http

import org.apache.spark.sql.DataFrame
import sttp.client4.{Request, Response}
import sttp.client4.quick.{quickRequest, RichRequest, UriContext}

import data.info.{Constants, SchemaInfo, TableInfo, UnityCatalogInfo}

object HttpUtils {
    val logPrefix: String = Constants.logPrefix

    def postRequest(
        targetUrl: String,
        headers: Map[String, String],
        payload: String
    ): Request[String] = {
        quickRequest
            .post(uri"$targetUrl")
            .headers(headers)
            .body(payload)
    }

    def makeRequest(request: Request[String]): Response[String] = {
        request.send()
    }

    def checkResponseSuccess(
        response: Response[String],
        disallowedCodes: Seq[Int]
    ): Boolean = {
        val isSuccess: Boolean =
            response.code.isSuccess && !disallowedCodes.contains(
                response.code.code
            )
        if (!isSuccess) {
            println(
                s"${logPrefix}Request failed with status ${response.code.code}: ${response.body}"
            )
            false
        }
        isSuccess
    }

    def getResponseAttribute(
        response: Response[String],
        attribute: String
    ): Option[String] = {
        if (checkResponseSuccess(response, Seq.empty))
            s""""$attribute"\\s*:\\s*"([^"]*)"""".r
                .findFirstMatchIn(response.body)
                .map(value => value.group(1))
        else None
    }

    def createSchema(
        unityInfo: UnityCatalogInfo,
        schema: SchemaInfo,
        disallowedCodes: Seq[Int] = Seq(409)
    ): Boolean = {
        val schemaUrl: String =
            HttpHelpers.getSchemaCreationUrl(unityInfo.baseUrl)
        val headers: Map[String, String] =
            HttpHelpers.getQueryHeaders(unityInfo.tokenType, unityInfo.token)
        val payload: String =
            HttpHelpers.getSchemaPayload(schema.catalog, schema.schema)
        val response = makeRequest(postRequest(schemaUrl, headers, payload))

        checkResponseSuccess(response, disallowedCodes)
    }

    def createTable(
        unityInfo: UnityCatalogInfo,
        table: TableInfo,
        exampleDF: DataFrame,
        disallowedCodes: Seq[Int] = Seq(409)
    ): Boolean = {
        val tableUrl: String =
            HttpHelpers.getTableCreationUrl(unityInfo.baseUrl)
        val headers: Map[String, String] =
            HttpHelpers.getQueryHeaders(unityInfo.tokenType, unityInfo.token)
        val payload: String =
            HttpHelpers.getTablePayload(exampleDF, unityInfo, table)
        val response = makeRequest(postRequest(tableUrl, headers, payload))

        checkResponseSuccess(response, disallowedCodes)
    }
}
