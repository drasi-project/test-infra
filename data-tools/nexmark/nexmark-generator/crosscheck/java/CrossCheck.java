// Copyright 2026 The Drasi Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import com.github.nexmark.flink.NexmarkConfiguration;
import com.github.nexmark.flink.generator.GeneratorConfig;
import com.github.nexmark.flink.generator.NexmarkGenerator;
import com.github.nexmark.flink.model.Auction;
import com.github.nexmark.flink.model.Bid;
import com.github.nexmark.flink.model.Event;
import com.github.nexmark.flink.model.Person;

import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Prints the official Nexmark generator's events in nexmark-generator's JSON
 * line format, with the V1 settings and the same fixed base time.
 *
 * <p>Args: events generators. With several generators, the stream is split as
 * upstream's {@code GeneratorConfig.split} does and merged round-robin, as
 * nexmark-generator does.
 */
public class CrossCheck {
	public static void main(String[] args) throws Exception {
		long events = Long.parseLong(args[0]);
		int generators = Integer.parseInt(args[1]);

		NexmarkConfiguration conf = new NexmarkConfiguration();
		conf.firstEventRate = 10_000_000;
		conf.nextEventRate = 10_000_000;
		conf.numEventGenerators = generators;
		conf.numEvents = events;
		GeneratorConfig config = new GeneratorConfig(conf, 1436918400000L, 1, events, -1, 1);
		List<GeneratorConfig> subs = config.split(generators);
		NexmarkGenerator[] gens = new NexmarkGenerator[generators];
		for (int i = 0; i < generators; i++) {
			GeneratorConfig sub = subs.get(i);
			gens[i] = new NexmarkGenerator(sub.reconfigure(sub, true));
		}

		long perGenerator = events / generators;
		BufferedWriter out = new BufferedWriter(new OutputStreamWriter(System.out, StandardCharsets.UTF_8), 1 << 20);
		StringBuilder sb = new StringBuilder(1024);
		for (long position = 0; position < events; position++) {
			// Round-robin; the last generator's extra events come at the end.
			int i = position < generators * perGenerator ? (int) (position % generators) : generators - 1;
			long eventId = gens[i].getNextEventId();
			Event e = gens[i].next().event;
			sb.setLength(0);
			sb.append("{\"event_id\":").append(eventId).append(",\"event_type\":");
			if (e.newPerson != null) {
				Person p = e.newPerson;
				sb.append("\"person\",\"person\":{\"id\":").append(p.id);
				str(sb, "name", p.name);
				str(sb, "emailAddress", p.emailAddress);
				str(sb, "creditCard", p.creditCard);
				str(sb, "city", p.city);
				str(sb, "state", p.state);
				sb.append(",\"dateTime\":").append(p.dateTime.toEpochMilli());
				str(sb, "extra", p.extra);
			} else if (e.newAuction != null) {
				Auction a = e.newAuction;
				sb.append("\"auction\",\"auction\":{\"id\":").append(a.id);
				str(sb, "itemName", a.itemName);
				str(sb, "description", a.description);
				sb.append(",\"initialBid\":").append(a.initialBid).append(",\"reserve\":").append(a.reserve)
					.append(",\"dateTime\":").append(a.dateTime.toEpochMilli())
					.append(",\"expires\":").append(a.expires.toEpochMilli())
					.append(",\"seller\":").append(a.seller).append(",\"category\":").append(a.category);
				str(sb, "extra", a.extra);
			} else {
				Bid b = e.bid;
				sb.append("\"bid\",\"bid\":{\"auction\":").append(b.auction).append(",\"bidder\":").append(b.bidder)
					.append(",\"price\":").append(b.price);
				str(sb, "channel", b.channel);
				str(sb, "url", b.url);
				sb.append(",\"dateTime\":").append(b.dateTime.toEpochMilli());
				str(sb, "extra", b.extra);
			}
			sb.append("}}\n");
			out.write(sb.toString());
		}
		out.flush();
	}

	private static void str(StringBuilder sb, String key, String value) {
		sb.append(",\"").append(key).append("\":\"");
		for (int i = 0; i < value.length(); i++) {
			char c = value.charAt(i);
			if (c == '\\' || c == '"') {
				sb.append('\\');
			}
			sb.append(c);
		}
		sb.append('"');
	}
}
