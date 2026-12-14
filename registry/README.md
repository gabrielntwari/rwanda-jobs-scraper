# Rwanda source directory

Candidates are unverified leads. Hosts are deduplicated after stripping www. A branch or map listing does not establish ownership, recruitment activity or an open position. Portal leads include international careers services with unconfirmed Rwanda coverage.

- [Overture Maps Places, November 2026](https://stac.overturemaps.org/2026-11-18.0/places/place/collection.json), Rwanda address records with websites, credited by place ID. [Attribution](https://docs.overturemaps.org/attribution/). Data from Meta, Microsoft, Uberall, OpenTravel and Overture under [CDLA Permissive 2.0](CDLA-Permissive-2.0.txt). Records with additional licenses excluded.
- [OpenAlex](https://openalex.org) Rwanda institutions, CC0, linked by identifier. Research denotes directory origin.
- Portal leads are a manually compiled research list. Monthly discovery checks HTTPS homepages, observes robots rules and writes potential links for review to GitHub Actions artifacts. Redirects and inaccessible sites require review. No candidate can write a vacancy.
- [NGO Explorer Rwanda export](https://ngoexplorer.org/country/rwa/download), including organizations operating across more than 50 countries. Contains public sector information from the Charity Commission for England and Wales licensed under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/). Reported activities in Rwanda do not imply a local office or a hiring commitment.

## Snapshot fields

The December 13, 2026 survey covers all distinct hosts from both lists. [Initial discovery](https://github.com/gabrielntwari/rwanda-jobs-scraper/actions/runs/49137190105) and [extension](https://github.com/gabrielntwari/rwanda-jobs-scraper/actions/runs/49137530109) recorded the first same-site or supported hiring platform link per host. Only HTTPS pages were considered. The stored links omit query parameters and fragments. Review manually before using.

A robots status means discovery stopped at the policy check. An HTTP status means the homepage was requested. A DNS or TLS error may be temporary. A link or heading match can be a false positive. A failed check does not imply that an employer has stopped hiring.

[Page checks](https://github.com/gabrielntwari/rwanda-jobs-scraper/actions/runs/49138063648) look for JobPosting markup or a career-related heading. The school feed was added after checking individual job records for local addresses, application links and dates. Other matches remain leads.

### Employer links collected 14 December 2026

[Employer directory](employer_links.csv) includes public company entries from [StartupBlink Rwanda](https://www.startupblink.com/top-startups/rwanda) and linked Kigali industry rankings, [Glassdoor Kigali](https://www.glassdoor.com/Explore/top-companies-kigali-rwanda_IL.14,27_IS6420.htm) and its Kigali sector lists, and [Wikipedia](https://en.wikipedia.org/wiki/List_of_companies_of_Rwanda). StartupBlink and Glassdoor exposed partial lists. Wikipedia includes historical firms. Entries retain directory names, so aliases and overlaps exist. The website field is a research lead. Career links may cover multiple countries or be unavailable. A blank career link indicates an unresolved entry.

Weekly checks use one URL per host, prioritizing career pages over general homepages within a row. Only keys in feeds.csv have collectors. Kazispace is a portal and the collector reads its initial public results page. Roles beyond that page may be missed.

## December 14 expansion

The [weekly survey](https://github.com/gabrielntwari/rwanda-jobs-scraper/actions/runs/49300224838) covers the entire directory, additional employers and portal leads. Each full run produces a career-page-review CSV for review. A host may be inaccessible or have no hiring page. Discovered links never enroll themselves in database collection.

Application links on Sources are derived from the configured hiring systems or manually reviewed employer directory. A feed may have no local matches. International employer boards are filtered for Rwanda or Kigali, with Canonical's EMEA and worldwide roles shown separately. The location filter separates explicitly worldwide or EMEA remote records from Rwanda listings. Applicants should check the original employer's country and work permit conditions.

Job portal collectors read the public results or feed window provided by each service. Opportunity portals require Rwanda or Kigali in the title. Some feed windows contain only recent posts and may omit older vacancies. NGO Job Board excludes its expired section. A failed check indicates unknown availability.
