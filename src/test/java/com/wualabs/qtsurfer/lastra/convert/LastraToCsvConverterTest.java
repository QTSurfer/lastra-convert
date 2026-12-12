package com.wualabs.qtsurfer.lastra.convert;

import com.wualabs.qtsurfer.parquet.ParquetWriter;
import com.wualabs.qtsurfer.lastra.Lastra;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class LastraToCsvConverterTest {

    @TempDir
    Path tempDir;

    @Test
    void writesFullPrecisionDoublesForOrdinaryRows() throws Exception {
        File lastraFile = tempDir.resolve("ordinary.lastra").toFile();
        buildLastra(lastraFile, new long[] {1000L, 2000L}, new double[] {101.5, 99.0});

        String csv = convertToCsv(lastraFile);

        assertThat(csv).isEqualTo("timestamp,close\n1000,101.5\n2000,99\n");
    }

    @Test
    void naNDoubleColumnBecomesBlank_insteadOfCrashing() throws Exception {
        // A close-only ticker row (e.g. a raw on-chain trade with no open/high/low) legitimately
        // has NaN in an unpopulated DOUBLE column -- must export as an empty field, not throw.
        File lastraFile = tempDir.resolve("with-nan.lastra").toFile();
        buildLastra(lastraFile, new long[] {1000L, 2000L}, new double[] {Double.NaN, 99.0});

        String csv = convertToCsv(lastraFile);

        assertThat(csv).isEqualTo("timestamp,close\n1000,\n2000,99\n");
    }

    @Test
    void infiniteDoubleColumnBecomesBlank_insteadOfCrashing() throws Exception {
        File lastraFile = tempDir.resolve("with-inf.lastra").toFile();
        buildLastra(
                lastraFile,
                new long[] {1000L, 2000L},
                new double[] {Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY});

        String csv = convertToCsv(lastraFile);

        assertThat(csv).isEqualTo("timestamp,close\n1000,\n2000,\n");
    }

    @Test
    void exportsEveryRowOfAFileWithSeveralRowGroupsAndEvents() throws Exception {
        // Several row groups plus events used to produce a footer the reader could not use for
        // the events (lastra-java before 0.8.7); the series must export whole either way.
        File lastraFile = tempDir.resolve("row-groups-events.lastra").toFile();
        try (var out = new java.io.FileOutputStream(lastraFile);
             var writer = new com.wualabs.qtsurfer.lastra.LastraWriter(out)) {
            writer.setRowGroupSize(2)
                    .addSeriesColumn("timestamp", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT)
                    .addSeriesColumn("close", Lastra.DataType.DOUBLE, Lastra.Codec.ALP)
                    .addEventColumn("ts", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT)
                    .addEventColumn("type", Lastra.DataType.BINARY, Lastra.Codec.VARLEN);
            // timestamps need not be sorted: the row-group statistics are real minimum and maximum
            writer.writeSeries(5,
                    new long[] {3000L, 1000L, 5000L, 2000L, 4000L},
                    new double[] {1.5, 2.5, 3.5, 4.5, 5.5});
            writer.writeEvents(2,
                    new long[] {1000L, 2000L},
                    new byte[][] {"BUY".getBytes(StandardCharsets.UTF_8), "SELL".getBytes(StandardCharsets.UTF_8)});
        }

        String csv = convertToCsv(lastraFile);

        assertThat(csv).isEqualTo("timestamp,close\n3000,1.5\n1000,2.5\n5000,3.5\n2000,4.5\n4000,5.5\n");
    }

    @Test
    void aSeriesWithColumnsAndNoRowsExportsNothingInsteadOfFailing() throws Exception {
        File lastraFile = tempDir.resolve("no-rows.lastra").toFile();
        try (var out = new java.io.FileOutputStream(lastraFile);
             var writer = new com.wualabs.qtsurfer.lastra.LastraWriter(out)) {
            writer.addSeriesColumn("timestamp", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT)
                    .addSeriesColumn("close", Lastra.DataType.DOUBLE, Lastra.Codec.ALP);
        }

        assertThat(convertToCsv(lastraFile)).isEmpty();
    }

    private void buildLastra(File lastraFile, long[] timestamps, double[] closes) throws Exception {
        File parquetFile = tempDir.resolve(lastraFile.getName() + ".parquet").toFile();

        org.apache.parquet.schema.MessageType schema = org.apache.parquet.schema.Types.buildMessage()
                .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64).named("timestamp")
                .required(org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE).named("close")
                .named("ticker");

        try (var writer = ParquetWriter.<Object[]>writeFile(schema, parquetFile,
                (record, vw) -> {
                    vw.write("timestamp", record[0]);
                    vw.write("close", record[1]);
                })) {
            for (int i = 0; i < timestamps.length; i++) {
                writer.write(new Object[] {timestamps[i], closes[i]});
            }
        }

        var converter = ParquetToLastraConverter.builder(parquetFile)
                .map("timestamp", Lastra.DataType.LONG, Lastra.Codec.DELTA_VARINT)
                .map("close", Lastra.DataType.DOUBLE, Lastra.Codec.ALP)
                .build();

        try (var out = new java.io.FileOutputStream(lastraFile)) {
            converter.convert(out);
        }
    }

    private String convertToCsv(File lastraFile) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        new LastraToCsvConverter(lastraFile).convert(out);
        return out.toString(StandardCharsets.UTF_8);
    }
}
