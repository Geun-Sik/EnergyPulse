package dev.energy;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import org.apache.flink.api.connector.sink2.*;

final class ClickSink implements Sink<String>{
    private final String table;
    ClickSink(String table){this.table=table;}
    @Override public SinkWriter<String> createWriter(WriterInitContext ctx){return new Writer(table);}
    static class Writer implements SinkWriter<String>{
        final URI uri;final String auth;final List<String> batch=new ArrayList<>();
        final HttpClient client=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(8)).build();
        Writer(String table){
          uri=URI.create(EnergyJob.required("CH_URL")+"/?query="+URLEncoder.encode("INSERT INTO energy."+table+" FORMAT JSONEachRow",StandardCharsets.UTF_8));
          auth="Basic "+Base64.getEncoder().encodeToString((EnergyJob.required("CH_USER")+":"+EnergyJob.required("CH_PASSWORD")).getBytes(StandardCharsets.UTF_8));
        }
        public void write(String item,Context c)throws IOException,InterruptedException{batch.add(item);if(batch.size()>=48)flush(false);}
        public void flush(boolean end)throws IOException,InterruptedException{
            if(batch.isEmpty())return;
            var req=HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(30)).header("Authorization",auth)
                .POST(HttpRequest.BodyPublishers.ofString(String.join("\n",batch),StandardCharsets.UTF_8)).build();
            var resp=client.send(req,HttpResponse.BodyHandlers.ofString());
            if(resp.statusCode()!=200)throw new IOException("ClickHouse HTTP insert failed: "+resp.statusCode());
            batch.clear();
        }
        public void close()throws Exception{flush(true);}
    }
}