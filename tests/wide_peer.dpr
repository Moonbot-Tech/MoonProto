program WidePeer;

{$APPTYPE CONSOLE}

// Compile with the MoonBot MoonProto directory on the Delphi unit search path.
// The process exchanges actual packed Wide frames; its caller controls time/loss.
uses System.SysUtils, MoonProtoWideSliced, MoonProtoWideTransfers;

const Session = $87654321;

function Pattern(I: Integer): Byte;
begin
  Result := Byte((Int64(I) * 131 + (I shr 7) * 29 + (I shr 15) + 17) and $FF);
end;

function Hex(const Data: TBytes): string;
const Digits = '0123456789ABCDEF';
begin
  SetLength(Result, Length(Data) * 2);
  for var I := 0 to High(Data) do begin
    Result[2 * I + 1] := Digits[1 + Data[I] shr 4];
    Result[2 * I + 2] := Digits[1 + Data[I] and 15];
  end;
end;

function Unhex(const S: string): TBytes;
begin
  If Length(S) mod 2 <> 0 then raise Exception.Create('odd hex');
  SetLength(Result, Length(S) div 2);
  for var I := 0 to High(Result) do Result[I] := StrToInt('$' + Copy(S, 2 * I + 1, 2));
end;

function Frame(const H; HSize: Integer; Data: Pointer = nil; Size: Integer = 0): TBytes;
begin
  SetLength(Result, HSize + Size);
  Move(H, Result[0], HSize);
  If Size > 0 then Move(Data^, Result[HSize], Size);
end;

function ActiveBytes: Int64;
var State: TMemoryManagerState;
begin
  GetMemoryManagerState(State);
  Result := State.TotalAllocatedLargeBlockSize + State.TotalAllocatedMediumBlockSize;
  for var Pool in State.SmallBlockTypeStates do
    Inc(Result, Int64(Pool.UseableBlockSize) * Int64(Pool.AllocatedBlockCount));
end;

var
  W: TWideTransfers;
  Line: string;
  Args: TArray<string>;
  Bytes, Delivered: TBytes;
  H: TWideHeader;
  Ack: TWideACK;
  R: TWideReplace;
  RA: TWideReplaceAck;
  Reply: TWideReplyTo;
  ID: Word;
  NowMS, ProgressAt: Int64;
  UID: UInt64;
  Data: Pointer;
  Size, Cmd, DeliveryCount: Integer;
  DeliveryBytes: Int64;
  Accepted: Boolean;
begin
  DeliveryCount := 0;
  DeliveryBytes := 0;
  W := TWideTransfers.Create(Session, 64, 128 * 1024 * 1024);
  try
    Writeln('READY');
    Flush(Output);
    while not Eof(Input) do begin
      Readln(Line);
      Args := Line.Split([' ']);
      If Args[0] = 'QUIT' then break;
      If Args[0] = 'SEND' then begin
        Size := StrToInt(Args[1]);
        SetLength(Bytes, Size);
        for var I := 0 to High(Bytes) do Bytes[I] := Pattern(I);
        If not W.TrySend(Bytes, StrToInt(Args[2]), StrToInt64(Args[4]), ID, StrToUInt64(Args[3])) then
          raise Exception.Create('queue refused');
        Writeln('QUEUED ', ID);
      end else If Args[0] = 'NEXT' then begin
        NowMS := StrToInt64(Args[1]);
        Cmd := 0;
        Bytes := nil;
        If W.NextACK(Ack) then begin
          Cmd := 39;
          Bytes := Frame(Ack, SizeOf(Ack));
        end else If W.NextReplyTo(NowMS, Reply) then begin
          Cmd := 42;
          Bytes := Frame(Reply, SizeOf(Reply));
        end else If W.NextReplace(NowMS, 100, R) then begin
          Cmd := 40;
          Bytes := Frame(R, SizeOf(R));
        end else If W.NextData(NowMS, 100, StrToInt(Args[2]), H, Data, Size, StrToInt(Args[3])) then begin
          Cmd := 38;
          Bytes := Frame(H, SizeOf(H), Data, Size);
        end;
        Writeln('FRAME ', Cmd, ' ', Hex(Bytes));
      end else If Args[0] = 'PUSH' then begin
        Cmd := StrToInt(Args[1]);
        NowMS := StrToInt64(Args[2]);
        Bytes := Unhex(Args[3]);
        Delivered := nil;
        UID := 0;
        ProgressAt := NowMS;
        Accepted := True;
        case Cmd of
          38: Accepted := W.ReceiveData(TWideHeader(Pointer(Bytes)^), @Bytes[SizeOf(H)],
                Length(Bytes) - SizeOf(H), NowMS, Delivered, UID);
          39: W.ApplyACK(TWideACK(Pointer(Bytes)^), NowMS);
          40: begin
            Accepted := W.ReceiveReplace(TWideReplace(Pointer(Bytes)^), NowMS, RA);
            If Accepted then begin
              Writeln('REPLY 41 ', Hex(Frame(RA, SizeOf(RA))));
              Flush(Output);
              continue;
            end;
          end;
          41: W.ApplyReplaceAck(TWideReplaceAck(Pointer(Bytes)^), NowMS);
          42: Accepted := W.ReceiveReplyTo(TWideReplyTo(Pointer(Bytes)^), NowMS, UID, ProgressAt);
        else
          raise Exception.Create('bad command');
        end;
        If Length(Delivered) > 0 then begin
          for var I := 0 to High(Delivered) do
            If Delivered[I] <> Pattern(I) then raise Exception.CreateFmt('byte mismatch at %d', [I]);
          Inc(DeliveryCount);
          Inc(DeliveryBytes, Length(Delivered));
          Delivered := nil;
        end;
        Writeln('ACCEPT ', Ord(Accepted), ' ', UID, ' ', ProgressAt);
      end else If Args[0] = 'STATE' then begin
        W.Cleanup(StrToInt64(Args[1]));
        Writeln('STATE ', W.SendingCount, ' ', W.ReceivingCount, ' ', W.SendingBytes, ' ', W.ReceivingBytes,
          ' ', DeliveryCount, ' ', DeliveryBytes, ' ', ActiveBytes);
      end else raise Exception.Create('unknown operation');
      Flush(Output);
    end;
  finally
    W.Free;
  end;
end.
