%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(omp_load).

-moduledoc """
MQTT load client that checks the per-topic order of offline messages.

Each topic has publishers that send QoS 1 messages at a fixed total rate, and subscribers that
check what they receive. A payload holds the publisher number, its sequence number and the send
time. A subscriber counts duplicates, publisher sequence numbers that go back, and gaps. It also
keeps a hash of the whole received sequence, so all subscribers of a topic must end with the same
hash. The result is printed as one Erlang term.

Run: `erl -noshell -pa <ebin dirs> -run omp_load main key=value ...`. See `defaults/0`.
""".

-export([main/1]).

-define(MAX_LATENCY_MS, 120000).

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-doc "Run one load scenario from `key=value` arguments and halt.".
main(Args) ->
    Opts = maps:merge(defaults(), maps:from_list([parse_arg(Arg) || Arg <- Args])),
    %% Halt when the run fails in any linked process, so the VM does not keep running.
    {Pid, Ref} = spawn_monitor(fun() -> exit({result, run(Opts)}) end),
    receive
        {'DOWN', Ref, process, Pid, {result, Result}} ->
            io:format("~p.~n", [Result]),
            halt(0);
        {'DOWN', Ref, process, Pid, Reason} ->
            io:format(standard_error, "~p~n", [Reason]),
            halt(1)
    end.

%%------------------------------------------------------------------------------
%% Private
%%------------------------------------------------------------------------------

defaults() ->
    #{
        %% One host, or several separated by commas. Clients are spread over the hosts.
        host => ["emqx"],
        port => 1883,
        %% Number of topics, and subscribers and publishers per topic.
        topics => 10,
        subs => 100,
        pubs => 1,
        %% Messages per second per topic, over all its publishers.
        rate => 30,
        %% Seconds of publishing with the subscribers online.
        duration => 60,
        %% Seconds of publishing with the subscribers offline, for mode catchup.
        offline => 30,
        size => 64,
        mode => live,
        prefix => "offline/load",
        %% Seconds to wait for the last deliveries after publishing stops.
        drain => 60
    }.

parse_arg(Arg) ->
    [Key, Value] = string:split(Arg, "="),
    K = list_to_atom(Key),
    V =
        case K of
            host -> string:split(Value, ",", all);
            prefix -> Value;
            mode -> list_to_atom(Value);
            _ -> list_to_integer(Value)
        end,
    {K, V}.

run(#{topics := NTopics, subs := NSubs, mode := Mode, prefix := Prefix} = Opts) ->
    RunId = integer_to_list(erlang:system_time(second) rem 1000000),
    Topics = [
        iolist_to_binary([Prefix, "/", RunId, "/", integer_to_list(T)])
     || T <- lists:seq(1, NTopics)
    ],
    Hist = counters:new(?MAX_LATENCY_MS + 1, [write_concurrency]),
    Delivered = counters:new(1, [write_concurrency]),
    Ctx = #{opts => Opts, hist => Hist, delivered => Delivered, coordinator => self()},
    %% Subscribe everyone and wait until all subscriptions are acknowledged.
    Subs = [
        spawn_sub(
            Ctx,
            Topic,
            iolist_to_binary(["s", RunId, "-", integer_to_list(T), "-", integer_to_list(S)]),
            T + S
        )
     || {T, Topic} <- lists:enumerate(Topics), S <- lists:seq(1, NSubs)
    ],
    wait_all(Subs, subscribed),
    timer:sleep(2000),
    run_mode(Mode, Ctx, Topics, Subs).

run_mode(live, #{opts := #{duration := Duration}} = Ctx, Topics, Subs) ->
    T0 = now_ms(),
    Pubs = start_pubs(Ctx, Topics, Duration),
    Timeline = sample(Ctx, Duration),
    finish(Ctx, Subs, Pubs, T0, Timeline, #{});
run_mode(catchup, #{opts := #{duration := Duration, offline := Offline}} = Ctx, Topics, Subs) ->
    %% Take the subscribers offline and build a backlog.
    [Sub ! disconnect || Sub <- Subs],
    wait_all(Subs, disconnected),
    T0 = now_ms(),
    Pubs = start_pubs(Ctx, Topics, Offline + Duration),
    timer:sleep(Offline * 1000),
    %% Reconnect all subscribers at once while publishing continues.
    Reconnect = os:system_time(microsecond),
    [Sub ! {reconnect, Reconnect} || Sub <- Subs],
    Timeline = sample(Ctx, Duration),
    finish(Ctx, Subs, Pubs, T0, Timeline, #{reconnect_us => Reconnect}).

start_pubs(#{opts := #{pubs := NPubs}} = Ctx, Topics, Seconds) ->
    [
        spawn_pub(Ctx, Topic, P, T + P, Seconds)
     || {T, Topic} <- lists:enumerate(Topics), P <- lists:seq(1, NPubs)
    ].

%% Delivered messages per second while publishing.
sample(#{delivered := Delivered}, Seconds) ->
    lists:map(
        fun(_) ->
            Before = counters:get(Delivered, 1),
            timer:sleep(1000),
            counters:get(Delivered, 1) - Before
        end,
        lists:seq(1, Seconds)
    ).

finish(#{opts := Opts, hist := Hist, delivered := Delivered}, Subs, Pubs, T0, Timeline, Extra) ->
    #{subs := NSubs, drain := Drain} = Opts,
    Published = [collect(Pub, published) || Pub <- Pubs],
    PublishedTotal = lists:sum([N || {_, _, N, _} <- Published]),
    Failed = lists:sum([F || {_, _, _, F} <- Published]),
    %% Wait for the remaining deliveries.
    Expected = PublishedTotal * NSubs,
    DrainMs = wait_delivered(Delivered, Expected, now_ms() + Drain * 1000),
    Reports = [collect(Sub, report) || Sub <- Subs],
    Extra#{
        opts => Opts,
        published => PublishedTotal,
        publish_failed => Failed,
        publish_rate => PublishedTotal * 1000 div max(1, now_ms() - T0 - DrainMs),
        delivered => counters:get(Delivered, 1),
        expected => Expected,
        drain_ms => DrainMs,
        timeline => Timeline,
        latency_ms => percentiles(Hist),
        order => check(Published, Reports),
        catchup_ms => catchup(Reports, Extra)
    }.

wait_delivered(Delivered, Expected, Deadline) ->
    Start = now_ms(),
    wait_delivered(Delivered, Expected, Deadline, Start).

wait_delivered(Delivered, Expected, Deadline, Start) ->
    Now = now_ms(),
    case counters:get(Delivered, 1) >= Expected orelse Now >= Deadline of
        true ->
            Now - Start;
        false ->
            timer:sleep(100),
            wait_delivered(Delivered, Expected, Deadline, Start)
    end.

%% Compare what each subscriber received with what the publishers sent.
check(Published, Reports) ->
    Sent = maps:from_list([{{Topic, P}, N} || {Topic, P, N, _} <- Published]),
    ByTopic = maps:groups_from_list(fun(#{topic := T}) -> T end, Reports),
    Incomplete = [
        Id
     || #{id := Id, topic := Topic, last := Last} <- Reports,
        lists:any(
            fun({{T, P}, N}) -> T =:= Topic andalso maps:get(P, Last, 0) =/= N end,
            maps:to_list(Sent)
        )
    ],
    Diverged = [
        Topic
     || {Topic, Rs} <- maps:to_list(ByTopic),
        length(lists:usort([{H, C} || #{hash := H, count := C} <- Rs])) > 1
    ],
    #{
        backwards => lists:sum([B || #{backwards := B} <- Reports]),
        duplicates => lists:sum([D || #{duplicates := D} <- Reports]),
        gaps => lists:sum([G || #{gaps := G} <- Reports]),
        incomplete_subscribers => length(Incomplete),
        incomplete_sample => lists:sublist(Incomplete, 5),
        %% Messages that a subscriber never received, for example because retention deleted them.
        missing => lists:sum([
            lists:sum([N || {{T, _}, N} <- maps:to_list(Sent), T =:= Topic]) - Count + Duplicates
         || #{topic := Topic, count := Count, duplicates := Duplicates} <- Reports
        ]),
        diverged_topics => length(Diverged),
        broker_disconnects => length([R || #{disconnected := R} <- Reports])
    }.

catchup(Reports, #{reconnect_us := _}) ->
    Times = lists:sort([Ms || #{caught_up_ms := Ms} <- Reports, Ms =/= undefined]),
    #{
        caught_up => length(Times),
        of_subscribers => length(Reports),
        p50 => nth_pct(Times, 50),
        p99 => nth_pct(Times, 99),
        max => nth_pct(Times, 100)
    };
catchup(_Reports, #{}) ->
    undefined.

nth_pct([], _) -> undefined;
nth_pct(Sorted, Pct) -> lists:nth(max(1, (length(Sorted) * Pct + 99) div 100), Sorted).

percentiles(Hist) ->
    Counts = [counters:get(Hist, I) || I <- lists:seq(1, ?MAX_LATENCY_MS + 1)],
    Total = lists:sum(Counts),
    Marks = [{p50, 0.5}, {p90, 0.9}, {p99, 0.99}, {p999, 0.999}, {max, 1.0}],
    maps:from_list([{Name, pct(Counts, Total * F)} || {Name, F} <- Marks, Total > 0]).

pct(Counts, Target) -> pct(Counts, Target, 0, 0).

pct([], _Target, _Acc, Ms) ->
    Ms;
pct([0 | Rest], Target, Acc, Ms) ->
    pct(Rest, Target, Acc, Ms + 1);
pct([C | Rest], Target, Acc0, Ms) ->
    Acc = Acc0 + C,
    case Acc >= Target of
        true -> Ms;
        false -> pct(Rest, Target, Acc, Ms + 1)
    end.

wait_all(Pids, Tag) ->
    lists:foreach(
        fun(Pid) ->
            receive
                {Tag, Pid} -> ok
            after 60000 -> error({timeout, Tag})
            end
        end,
        Pids
    ).

collect(Pid, Tag) ->
    Pid ! {Tag, self()},
    receive
        {Tag, Pid, Value} -> Value
    after 60000 -> error({timeout, Tag})
    end.

connect(#{opts := #{host := Hosts, port := Port}}, ClientId, Slot) ->
    {ok, C} = emqtt:start_link([
        {host, lists:nth(Slot rem length(Hosts) + 1, Hosts)},
        {port, Port},
        {clientid, ClientId},
        {proto_ver, v5},
        {clean_start, true},
        %% The client pings at most once per period after its last packet, which can exceed the
        %% broker's limit of 1.5 periods while a subscriber waits for messages.
        {keepalive, 0}
    ]),
    {ok, _} = emqtt:connect(C),
    C.

%% Subscriber

spawn_sub(#{coordinator := Coordinator} = Ctx, Topic, ClientId, Slot) ->
    spawn_link(fun() ->
        process_flag(trap_exit, true),
        C = connect(Ctx, ClientId, Slot),
        {ok, _, [1]} = emqtt:subscribe(C, Topic, 1),
        Coordinator ! {subscribed, self()},
        sub_loop(Ctx, #{
            client => C,
            id => ClientId,
            slot => Slot,
            topic => Topic,
            last => #{},
            count => 0,
            hash => 0,
            backwards => 0,
            duplicates => 0,
            gaps => 0,
            reconnect => undefined,
            caught_up_ms => undefined
        })
    end).

sub_loop(#{hist := Hist, delivered := Delivered, coordinator := Coordinator} = Ctx, S0) ->
    receive
        {publish, #{payload := <<P:16, Seq:32, Ts:64, _/binary>>}} ->
            Now = os:system_time(microsecond),
            Ms = min(?MAX_LATENCY_MS, max(0, (Now - Ts) div 1000)),
            counters:add(Hist, Ms + 1, 1),
            counters:add(Delivered, 1, 1),
            sub_loop(Ctx, received(P, Seq, Ts, Now, S0));
        disconnect ->
            #{client := C} = S0,
            ok = emqtt:disconnect(C),
            Coordinator ! {disconnected, self()},
            sub_loop(Ctx, S0);
        {reconnect, At} ->
            #{id := Id, slot := Slot} = S0,
            sub_loop(Ctx, S0#{client := connect(Ctx, Id, Slot), reconnect := At});
        {report, From} ->
            From ! {report, self(), maps:without([client, reconnect], S0)},
            sub_loop(Ctx, S0);
        {'EXIT', _, normal} ->
            sub_loop(Ctx, S0);
        {'EXIT', _, Reason} ->
            %% Keep the subscriber, so the report shows what it received before the broker
            %% closed the connection.
            sub_loop(Ctx, S0#{disconnected => Reason})
    end.

received(P, Seq, Ts, Now, #{last := Last, count := Count, hash := Hash} = S0) ->
    Prev = maps:get(P, Last, 0),
    S1 =
        if
            Seq =:= Prev + 1 -> S0;
            Seq =< Prev -> S0#{duplicates := maps:get(duplicates, S0) + 1};
            true -> S0#{gaps := maps:get(gaps, S0) + 1}
        end,
    S2 =
        case Seq < Prev of
            true -> S1#{backwards := maps:get(backwards, S1) + 1};
            false -> S1
        end,
    S = caught_up(Ts, Now, S2),
    S#{
        last := Last#{P => max(Prev, Seq)},
        count := Count + 1,
        hash := erlang:phash2({Hash, P, Seq})
    }.

%% The first message published after the reconnect ends the backlog, because delivery is ordered.
caught_up(Ts, Now, #{reconnect := At, caught_up_ms := undefined} = S) when
    is_integer(At), Ts >= At
->
    S#{caught_up_ms := (Now - At) div 1000};
caught_up(_Ts, _Now, S) ->
    S.

%% Publisher

spawn_pub(#{opts := #{rate := Rate, pubs := NPubs, size := Size}} = Ctx, Topic, P, Slot, Seconds) ->
    spawn_link(fun() ->
        C = connect(
            Ctx,
            iolist_to_binary([
                "p", integer_to_list(erlang:unique_integer([positive])), "-", integer_to_list(P)
            ]),
            Slot
        ),
        IntervalUs = 1000000 * NPubs div Rate,
        Start = os:system_time(microsecond),
        End = Start + Seconds * 1000000,
        Pad = binary:copy(<<0>>, max(0, Size - 14)),
        %% Spread the publishers of one topic over the interval.
        First = Start + (P - 1) * IntervalUs div NPubs,
        {N, Failed} = pub_loop(C, Topic, P, Pad, First, IntervalUs, End, 1, 0),
        receive
            {published, From} -> From ! {published, self(), {Topic, P, N, Failed}}
        end
    end).

pub_loop(C, Topic, P, Pad, Next, IntervalUs, End, Seq, Failed) when Next < End ->
    Wait = (Next - os:system_time(microsecond)) div 1000,
    Wait > 0 andalso timer:sleep(Wait),
    %% A publisher behind its schedule stops at the end time with fewer messages.
    case os:system_time(microsecond) < End of
        true -> pub_one(C, Topic, P, Pad, Next, IntervalUs, End, Seq, Failed);
        false -> pub_loop(C, Topic, P, Pad, End, IntervalUs, End, Seq, Failed)
    end;
pub_loop(C, _Topic, _P, _Pad, _Next, _IntervalUs, _End, Seq, Failed) ->
    ok = emqtt:disconnect(C),
    {Seq - 1, Failed}.

pub_one(C, Topic, P, Pad, Next, IntervalUs, End, Seq, Failed) ->
    Payload = <<P:16, Seq:32, (os:system_time(microsecond)):64, Pad/binary>>,
    case emqtt:publish(C, Topic, Payload, 1) of
        {ok, #{reason_code := RC}} when RC < 16#80 ->
            pub_loop(C, Topic, P, Pad, Next + IntervalUs, IntervalUs, End, Seq + 1, Failed);
        _ ->
            %% Not stored: the sequence number is reused, so subscribers see no gap.
            pub_loop(C, Topic, P, Pad, Next + IntervalUs, IntervalUs, End, Seq, Failed + 1)
    end.

now_ms() -> erlang:monotonic_time(millisecond).
