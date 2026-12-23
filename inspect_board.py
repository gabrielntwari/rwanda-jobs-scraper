from discover import read_page, BeautifulSoup,json
for row in json.loads(read_page('https://careers.mtn.co.rw/api/jobs')[2])['data']:
 if row.get('audience')=='public': print(row['jobId'],' '.join(BeautifulSoup(row['experience'],'html.parser').stripped_strings)[:350])
